# ADR 0045：逻辑对象权威存储与历史迁移

- 状态：Partially implemented；Resource/Claim 首批文件 API 与迁移已实现，其余域/执行器和全局预算未完成
- 日期：2026-09-09
- 关联：ADR-0044、Storage Engine v2、文件快照权威读与全进程内存预算要求

## 最终目标与实施顺序

事务 WAL 仍是提交与恢复依据；同一提交中的逻辑对象、历史边界、审计与索引水位必须共享原子发布，不建立第二个事务系统。服务读取的权威对象来自固定文件快照，而不是全量历史 Vec。索引只返回候选；权威复核、租户与双时态过滤不能被索引覆盖率替代。

依赖顺序：先提供有序历史增补的原子 checkpoint 原语；再交付 Resource/Claim 的通用键、规范化对象版本、关闭边界与 WAL 同批发布；在启动时迁移既有完整历史；接入 Resource 点查/搜索与 Claim 当前/历史列表；最后扩展所有对象域、查询执行器及 GraphRAG，共享预算并移除内存 payload 权威。恢复、目录、排序、索引与执行器都必须最终纳入全局 memory governor。第一批接口接入不等于最后的超内存目标已经完成。

## 模块职责

- `storage-local/history.rs`：有序历史增补、输入校验、与现有物理历史稳定归并、重复版本 byte identity、统一 Manifest 原子切换与 reader lease。只认识通用 Mutation/commit，不依赖 Engine 或 WAL。
- `storage-local/checkpoint_writer.rs`：抽取通用有序行流到 multi-Base 输出，复用已有段大小、空间准入、CRC/摘要、同句柄 deep reopen 和目录持久化。
- `engine/authority/`：领域键编码、对象 codec/身份验证、变更投影、迁移与文件快照访问；领域差异通过明确接口扩展，不向 `engine.rs` 堆积实现。
- `engine/persistence.rs`：将 durable record 和投影放入同一个 MutationBatch；WAL durable 后才 publish。查询不在 storage 落后于 Engine head 时静默读取旧值。

每个 Rust 文件硬上限 3000 行；基础库保持 safe Rust 与原依赖方向。新协议使用固定 UTF-8/整数编码与已有 canonical JSON，不引入架构相关字节。

## 键、版本与历史区间

内部对象键具有固定版本和 domain，并对 length-prefixed `(tenant, logical_id)` 做 BLAKE3。用户原始 ID 不能与系统事务键、其他租户或其他 domain 混淆；对象 payload 仍保存完整身份，解码时重新核对键、domain、tenant、ID 与序列，摘要碰撞或文件错配必须报错。

每次对象变更写同一个逻辑键，其物理 commit 是 `system_from`。payload 规范化为 `system_to = None`，由 MVCC 选择版本。业务 Delete 仍保存具有 `deleted = true` 的版本，不提前丢失删除版本、审计和历史；对外读取在选择后隐藏它。

已有 API 会在历史响应中暴露后续已知的 `system_to`。因此不能简单返回规范化 payload，也不能原地改写旧 Base。关闭前一版本时，在相同事务写入独立 closure 键 `(domain, tenant, id, previous_system_from)`，payload 绑定身份和唯一 `system_to`。读取固定 requested snapshot 与 observed head：前者选对象，后者取 closure，按原语义补全历史结束边界。当前 head 读取可省略 closure；两份 reader 都必须在同一个 Engine state read guard 下捕获，随后释放 guard，避免写入或维护改变这次请求的观察边界。

所有候选对象先核对身份与 `system_from <= snapshot`；closure 必须满足 `object.system_from < system_to <= observed_head`，且 historical winner 不得在 requested snapshot 之前关闭。错误、缺失的必要版本或 storage 落后返回错误，不回退内存。返回列表继续按逻辑 ID 排序，不能把哈希键物理顺序当作 API 顺序。

`SnapshotReader::get_row` 与 batch `SnapshotRow` 同时携带已验证的 commit/type/schema；Engine 对对象的 `system_from`、closure 的 `system_to` 和 coverage head 逐一核对物理 commit，不能仅相信 JSON 自报序列。旧 payload-only `get` 保留为 helper。所有新事务先准备整个投影 batch，确认 storage head 等于 Engine head，才追加 WAL；超限在 durable commit 之前失败。列表扫描采用最多 limit 个对象的有序集合，避免按全部匹配行收集 payload；历史 closure 只对最终保留结果读取。

## 原子迁移与兼容

原库只含 `system:wal-record:{seq}`。启动先执行现有 WAL/checkpoint 完整性与连续序列校验，回放到已知 state；从 Resource/Claim 保留历史构造规范化对象和 closure。迁移排序仅保存引用/键，不复制全部 payload；初期仍依赖既有 Engine 全量恢复，这个内存限制必须如实保留为未完成项，后续以有界外排/流式恢复替换。

存储增补 API 只允许在调用方指定且等于当前 head 的序列执行，不创造新业务提交；输入严格按 `(key, commit)` 升序，commit 非零且不晚于 head。旧物理行全部保留，相同版本只允许完全相同的 type/schema/operation/payload。输入乱序、冲突、超限或迭代错误时不得改变活动 Manifest/head。输出完成、fsync、deep reopen 后才原子发布 Manifest；失败输出沿用 orphan 回收，不删除原文件。旧 reader 继续固定旧 view，备份与迁移由同一 maintenance mutex 串行化。

迁移覆盖标记也在这次 Manifest 切换中写入，带 projection version 和覆盖 head。正常提交将标记与 record/object/closure 一起更新。缺失或落后的标记触发完整历史增补并 byte-identity 核对；未知版本或超前水位启动失败。任何已存在的冲突对象不得被迁移覆盖。仅标记齐全不能替代故障测试、格式校验和历史 oracle。

恢复窗口复核补充：启动若发现原持久 head 尚未完整覆盖，后续 WAL tail 虽可发布对象/closure，但**不得发布完整覆盖标记**。即使 tail 中途自动 freeze/compaction 后崩溃，下一次启动仍必须识别为未迁移；仅最终历史增补的原子 Manifest 切换才建立完整覆盖证明。新的正常提交只在成功迁移并完成 open 后执行。回归测试必须显式持久化迁移前 tail，然后销毁进程状态重开，不能只测一次不中断的迁移。

覆盖键按 head 独立命名 `system:object-projection:1:coverage:{head:020}`，不在一个全局 ID 下累计每个事务的 MVCC 版本。启动对已知 head 做单键检查，不遍历覆盖历史；每个 coverage key 至多一条记录，避免单一全局历史不断跨 group 增长及触发单 ID 段上限。前一实现的全局键不作为新完整性证明，缺失新键时执行幂等增补并保留旧物理历史。覆盖记录的总体空间仍需后续安全保留策略治理，不能将键分散误称为已经解决所有空间增长。

## 性能与故障裁决

关闭边界是小 payload，只在历史查询需要时读取；对象仍使用已实现的 metadata-first 点查与 paged payload。迁移一趟归并旧历史和有序新增历史，按已有目标段大小输出；不把新对象全部收集为 PhysicalRow Vec。查询释放 Engine 锁后才做文件 I/O。

新增物理对象会增加 WAL 派生存储字节与写放大，必须测量；当前仍保留事务行以维持 WAL/checkpoint 逐条核对，不能宣称已解决恢复内存或完整存储冗余。全局预算、所有权威读取迁移、typed property 列、局部 checkpoint 与 HDD 设备调度仍是完整目标的必需项。

## 硬门禁

1. 存储增补：空/有序/多段、重复相同、重复冲突、乱序、未来/零序列、输入中途失败、空间限制；失败前后 head/Manifest/历史读取不变；成功 reopen、旧快照 lease 与备份一致。
2. 投影：跨租户、跨 domain、特殊/长 ID 的键稳定与身份校验；Put→更新→Delete、Claim 状态转换、每个 snapshot 的历史结束边界与独立 oracle 相同。
3. 迁移：旧 record-only Base/Run 加 WAL tail，首次迁移、幂等 reopen、覆盖标记异常和已存在冲突；不能只测新库。
4. 服务：清空测试中的内存历史后仍能通过已接入 API 返回正确文件对象；注入 storage 落后/对象损坏必须失败。HTTP restart E2E 断言实际 storage point 计数增长，不能只检查响应文本。
5. 在 `${PERSISTENT_DIR}` 持久路径执行集成和生产构建的端到端性能诊断；记录读取量、延迟、额外字节及缓存边界。未有真实 HDD cold 数据不能称 HDD SLA。
6. 全工作区 fmt/clippy/tests、正式文档/3000 行门禁、Raw/压缩 E2E、原生 x86-64/ARM64、双向备份互操作。

## 首批实现与验证记录

已实现上述通用有序历史增补、带物理头部的 snapshot row、Resource/Claim 投影与 closure、提交前 preflight、旧库自动迁移和三个服务读取入口。新增 4 个存储测试及 11 个 Engine 测试，包括先复现再修复的迁移前 tail 持久化中断、旧全局覆盖键迁移及独立 coverage 键证明。本地全工作区 fmt/clippy/tests、production 构建、两种 HTTP E2E 与架构/正式文档门禁通过。原生双架构和备份互操作继续由每次提交 CI 阻断，不能以本地结果代替。

手动 production 文件 API 诊断完成 4 种缓存/压缩配置、当前/历史各 30 批次，并逐对象对拍旧内存 oracle。修正 coverage 布局后的原始数据见 `performance-reports/2026-09-09-engine-authority-final.json`，解释见 PERFORMANCE；无 cache 的读取成本明确高于旧全内存路径，完整工作集 cache 可用时则避免了反向历史线性扫描。所有 physical read 增量为 0，未完成真实 HDD cold 性能、超内存、全进程预算和其余查询入口，最终目标保持进行中。
