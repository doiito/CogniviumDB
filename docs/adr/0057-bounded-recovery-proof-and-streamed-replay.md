# ADR-0057：有界恢复对照与流式重放

- 状态：Accepted；设计先于实现
- 日期：2026-09-10
- 前置：ADR-0042/0048/0055/0056

## 目标、顺序与非目标

HDD 设计要求恢复受 scratch 预算约束，不用逐条随机回表替代全量内存。当前启动同时物化 WAL 帧、业务记录、checkpoint 记录及规范化 payload 对照，并对 checkpoint 全量排序。本变更先实现共通摘要 writer/分页序号证明表，再增加 WAL 打开 visitor，最后替换 Engine 恢复与 verify，并进行正确性、故障、兼容、性能及 E2E 验证。

本变更不删除任何 WAL，不改变 Manifest/帧/数据库格式，不改变 CRC 多项式或压缩、I/O 默认值。WAL 当前仍要求完整 1..H；未来裁剪必须另行设计持久 checkpoint 身份、连续覆盖 anchor、全部权威状态/幂等/Outbox、备份/复制保留约束。局部最大 Base 水位不能充当截断依据。

## 模块与内存合同

- common/ordinal_proof：按连续 1-based 序号索引的分页指纹表，每条 32-byte BLAKE3 加已核对标记。固定页最多 4096 条；页不扩容，页目录容量一次有界预留。按实际 Vec capacity 计入页数据与目录预算；分配失败、序号不连续、超预算均显式报错。表与业务类型、存储 provider 无关。
- common/stream_io：实现只累积 BLAKE3 的 Write sink，计数 checked u64；由 serde_json::to_writer 直接生成规范化摘要，不分配整条规范化 payload。摘要必须对解码后的 DurableRecord 序列化，不能哈希原始 JSON 字节，否则合法旧 writer 的字段顺序/空白差异会被误判。
- wal：新增 open visitor，在现有完整帧/CRC/封口摘要检查中逐帧回调；回调全部成功才允许 RecoverySync 与合法尾部截断。保留 collecting API 兼容。回调只产生暂存状态，不在封口证明结束前发布。
- engine/recovery：集中处理配置、对照、顺序重放、启动统计与语义 verify，减少 engine.rs 中的恢复编排。默认 fingerprint 预算 64 MiB，允许 64 byte..1 GiB，CLI/env 显式可调；不足返回 RECOVERY_PROOF_BUDGET，不称为数据损坏。此默认不是无限容量承诺，超过时必须增加预算；未来外部有界排序/磁盘证明 provider 另行设计。

证明表预算不包括一条物理帧（现有 64 MiB 硬上限）、解码记录、storage 游标/缓存、业务 State、索引构建及 allocator 元数据。State/历史与旧格式 reader 仍可能 O(N)，不能据此宣称全进程恢复已通过 1/2/4 GiB 门禁。表在恢复完成后释放，仅保留计数统计。

## 恢复协议与证明

1. 校验全部配置，获取数据库排他锁并校验 FORMAT。第一遍 WAL 只保留当前帧和业务记录，逐条验证物理/业务序号相同且连续，生成规范化 BLAKE3，追加到预算内证明表。完整 sealed hash 验证成功后才同步/修复合法尾部；预算或语义解码失败不截断既有 WAL。初始化新空目录仍遵守原初始化协议。
2. 按原协议打开 storage，获得完整持久前缀 D，要求 D <= H。以 scan_type_batches(batch_rows=1) 顺序消费 checkpoint 的 durable_record，不按每条序号做文件点读，也不排序。
3. 每行要求 schema=1、type 正确、resource_id 恰为 system:wal-record:{seq}、物理 commit_seq=业务 seq、1<=seq<=D。规范化摘要必须匹配第一遍 WAL 对应序号，且该序号此前未标记。最终恰好标记 D 条；范围+唯一性+计数证明覆盖 1..D，不依赖物理字符串键的字典序。D=0 仍扫描，拒绝异常可见日志行。
4. 第二遍顺序读 WAL，在 apply/publish 前逐条对照第一遍摘要，按 1..H 构建 State。seq<=D 只 apply；seq>D 使用现有 publish_storage_record 后 apply。第二遍结束要求 head/有效长度/完整尾部与已打开 WAL 相同，状态序号=H，再执行原 authority migration、索引恢复流程。失败不进入 ready。
5. WAL 文件由数据库锁固定，调用者须提供受信任 namespace；不声称抵抗恶意本机并发改写。第二遍有完整物理检查且逐条匹配首遍证明；晚到 I/O 错误可能已物化已验证前缀，重启可幂等恢复该前缀，不把恢复失败当作回滚。

语义 verify 保持提交锁与 WAL sync，使用同一流式 decoder，独立 State 和原 evidence linkage 检查，不收集/clone 全量记录；完成后还要求实际 head 等于打开实例 head 且没有尾部，拒绝运行中 WAL 被截短而报告较小的“有效数据库”。

## HDD 成本与观测

总成本明确为两遍 WAL 顺序读取、checkpoint 顺序合并扫描、每条规范化哈希、原有 storage 深度校验/尾部物化/State 与索引构建；不增加逐记录文件 Seek。相比原实现增加一遍 WAL 读取和哈希 CPU，换取移除全量 payload 暂存/排序。热缓存不能证明真实 HDD 启动更快，不预设延迟改进。BLAKE3 使用现有库支持的原生分派；不新增手写 SIMD 或修改持久 CRC 语义。

记录启动 WAL 条数、checkpoint 核对数、证明表峰值容量/预算、实际 WAL 扫描遍数及规范化字节数。它们是软件计数，不是设备 I/O 或全进程 RSS。基准保存原始 30 样本，区分组件开销、完整启动、压缩策略、缓存条件及 ${PERSISTENT_DIR} 介质证据。

## 硬门禁

### 性能细化：有界序列化缓冲（先实验后选择）

初次 30 对实验（源码 `189ba68`）显示，恢复核心的 Raw/adaptive 平均相对旧实现分别增加约 52%/57%，虽然对照容量由 2,244,256 降到 147,096 byte。不能把有界性写成延迟提速。除第二遍读取/解码外，逐小字段调用哈希 sink 可能增加分派和复制成本，因此增加独立的同记录/同规范化字节 CPU 对照：直接 sink 与 4/8/64 KiB BufWriter，30 对、交替顺序、完整摘要与字节数对拍。缓冲始终固定且 flush 必须成功，不保留整条编码。

仅在分项证据显示收益且语义/错误不变时选择缓冲；随后重跑恢复核心与完整启动基准、功能及 E2E 门禁。保留首次回归样本，不用不同运行窗口的数字冒充配对提速。缓冲不能消除额外 WAL 顺读，真实 HDD 冷读与全进程驻留仍待验。

选择记录：`be3951b` 的 4,862-byte 规范化业务记录、每样本 256 次、30 对 CPU 实验中，4/8/64 KiB 相对 direct 的平均变化为 -25.1%/-45.8%/-46.2%，95% 区间均低于零。采用 8 KiB 固定缓冲；不为该样本约 0.4 个百分点的跨窗口差异采用 64 KiB。额外缓冲单独报告，不混入摘要表容量，也不声称达到全进程预算。完整路径复测仍可能比旧恢复更慢。

### 验证项

- 共通表：空表、1-based 边界、分页边界、乱序核对、重复、缺失、错误摘要、预算耗尽、失败后表不变、容量始终不超预算；writer 与独立整字节 BLAKE3 对拍。
- WAL visitor：与原 collecting API 对拍 v1/v2/混合段，错误与 unwind 先于同步/截断，合法尾部与坏 CRC/封口摘要保持原行为。
- Engine：空库、纯 WAL、纯 checkpoint、checkpoint+tail、超过十条的字典序差异、多段、Raw/adaptive、历史/幂等/authority migration；checkpoint 元数据及内容不一致拒绝，预算不足保留 WAL 原字节，verify 拒绝 head 退缩。
- 默认及 fault-injection 测试、实际旧 writer、生产构建、3000 行/模块依赖/正式文档门禁、六组 E2E；原生 x64/ARM64 与双向备份 CI 不可用时明确待验，不能替代为交叉编译通过。
- 真实 HDD 冷缓存、受限 cgroup/超缓存数据与长 soak 仍是完整产品硬门禁，未测即未完成。
