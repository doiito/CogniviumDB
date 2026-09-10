# ADR-0055：独立校验的 WAL v2 与原子旧格式切换

- 状态：Accepted；先设计后实现，完整产品验收矩阵保持不变
- 日期：2026-09-10
- 前置：ADR-0003/0031/0038/0048/0054

## 问题与计划

v1 的 CRC 只覆盖 payload；若完整头中的长度位损坏成更大合法长度，恢复可能把已完成帧误判为未完成追加并截断。ADR-0054 的 sticky fence 解决失败之后继续写的问题，但不能补出磁盘上不存在的头校验。本轮首先扩展格式和 reader，再复用原子轮转切换旧格式，最后执行损坏/升级故障/进程/双原生架构/备份/性能门禁。备份发布耐久性、全局内存治理、批量同步和硬件故障仍分别追踪，不能把此项完成代替完整生产认证。

## v2 帧布局

所有整数 little-endian；magic 仍为 CGWL，commit marker 仍为 COMMIT!!。payload 上限 64 MiB、不新增压缩；payload CRC 与新 header CRC 均复用 common 的 CRC-32/IEEE 运行时内核。CRC 用于意外损坏检测，不是密码学认证。

| 偏移 | 字段 | 长度 | 不变量 |
|---:|---|---:|---|
| 0 | magic | 4 | CGWL |
| 4 | version | 2 | 2 |
| 6 | flags | 2 | 0；未知位拒绝 |
| 8 | payload length | 8 | header CRC 通过后才可信，上限 64 MiB |
| 16 | payload CRC | 4 | IEEE，覆盖完整 payload |
| 20 | commit sequence | 8 | 正数，等于 Manifest coverage 推导的物理帧序号 |
| 28 | header CRC | 4 | IEEE，覆盖前 28 字节，含 magic/version/flags/length/payload CRC/sequence |

header 固定 32 字节、marker 8 字节，比 v1 每帧增加 12 字节。不增加每笔同步次数；保持三片 vectored 写和故障分片字节 oracle。序号保护使合法帧重复、重排或跨 segment 错放也可被校验，而不只检测 payload bit flip。

## Manifest v2 与分段版本边界

新库使用 WAL Manifest format_version=2、current_frame_version=2；每个 sealed descriptor 增加 frame_version。读取 v1 时，缺失字段只默认成 1；v1 Manifest 只允许 v1 段，v2 允许继承 v1 sealed，但 current 必须是 v2。每个段只含一种帧版本；Manifest 而非未校验的帧头决定解析长度，禁止静默降级、段内混写和未知版本猜测。

v2 Manifest 必须在任何 v2 帧写入前同步发布，因此上一版本即使看到空 current 或部分 v2 header，也会先拒绝未知 Manifest 版本。Root FORMAT、CURRENT 路径、业务 payload 版本、Base v5、索引格式不变。受支持的降级方式是停服务后恢复升级前的已验证备份；不提供原地 v2→v1 writer 开关，不允许新旧锁协议进程混跑。

Manifest minimum bytes 按段的声明版本检查：v1 至少 28 字节、v2 至少 40 字节。ID 可以因孤儿跳号，commit coverage 仍从 1 连续；v2 header sequence、实际帧数、descriptor first/last 与 Engine payload sequence 全部交叉核对。保留有界单遍 CRC/BLAKE3 扫描，检查不得引入 sealed 文件第二次全量读取。

## 解码与尾部恢复

frame 模块拆为 header/version、完整写、decoder；decoder 接受显式 segment ID、frame version、first commit、已知文件长度与是否 current。RecoveredFrame 对外给出版本和核对后的 commit sequence，Engine 继续逐条检查 payload 序号，不能仅检查最后一条。

少于 v1 最小 header（20 字节）的物理尾部按既有未完成 header 处理；至少 20 字节时，先验证固定前缀必须与 Manifest 声明相同。v2 的 20～31 字节合法前缀仍是未完成 header；完整 32 字节必须先过 header CRC，再检查长度上限、sequence 和可用 payload/marker。头 CRC、版本、flags 或 sequence 错误一律返回损坏，绝不作为可截断尾部。完整 payload CRC/marker 错误同样拒绝。sealed 段不允许任何不完整尾部。

v1 完整头但不完整 payload/marker 无法区分真实未完成追加与长度损坏，返回非重试 WAL_LEGACY_TAIL_AMBIGUOUS；open 和只读 verifier 均保留原文件，不提供自动截断旁路。操作员应保留取证副本并从已验证备份恢复，或在独立修复流程中提供提交边界证据；该修复工具不由本 ADR 假定已存在。v1 物理不完整 header 的原有边界不变。任意介质截短、完整文件丢失、CRC 碰撞和恶意篡改仍不等于已获认证的故障模型。

## 首次写入前的原子升级

合法旧库 open/inspect 不因只读访问自动升级。首次新 append 先验证输入、序号和容量，再借用 ADR-0054 轮转协议：非空旧 current 流式计算摘要并成为 v1 sealed；空旧 current 不产生虚假 descriptor。两者都 create_new 分配新 v2 current，同步文件和目录，发布/同步 v2 Manifest，最后安装候选，之后才写本次业务帧。所有旧 sealed 原样保留；空旧 current 和失败暂存/孤儿也保留，不覆盖或顺手删除。

即使旧 current 未到段目标，也必须切换；即使旧 current 为空，也必须发布新的格式边界。检查 descriptor/目录/Manifest 预算、generation/ID/sequence 溢出在 I/O 前完成；升级失败不占用本次业务 key/sequence，上一提交不被撤销。rename 不确定性、unwind、exit、旧/新 Manifest 分支继续使用现有 fence、恢复同步和跳过孤儿 ID 的语义，不引入第二套发布状态机。

公开 wal metrics 增加 Manifest/current 帧版本和 legacy sealed 数。CLI 补齐已有 WalConfig 的 max_manifest_bytes/max_sealed_segments/max_directory_entries，以便容量不足的旧库显式、可审计地调整限制后升级；默认值不变，不能用无限扩大替代保留治理。

## 验证与性能门禁

1. bitwise IEEE 独立 oracle 与固定 v2 字节：完整 header 每个 bit 翻转、0/1/max sequence、空 payload/64 KiB/64 MiB 边界、未对齐/短读/Interrupted、新默认与故障 encoder 恒等；错误 length 在任何分配/截断前失败。
2. every-byte 合法 v2 tail、损坏头且伪装长 payload、重新计算头 CRC 的超限/错序号、重复/重排/错段帧、缺失/伪造版本字段、未知版本与禁用降级；只读/重开错误后文件逐字节不变。
3. 独立 v1 fixture、v1 sealed+current、空 current/纯空库、首次 cutover、混合版本历史、再次重开、原 key 幂等与备份。全部 13 个切换点的 Error/unwind 和独立 exit、旧/新 namespace 恢复；切换后再覆盖 v2 追加的全部 10 个位置。实际上一提交的 writer 必须拒绝新 Manifest，不改 WAL 字节。
4. 原有 368 默认测试及 storage/HTTP/故障门禁不削弱；原生 x86-64/ARM64、auto/portable CRC、Raw/adaptive、过滤 Off/On 和双向多段 WAL/v5 backup 必须覆盖 v2，并用固定旧夹具验证 v1 兼容。
5. 30 样本独立测 header CPU 成本、同 v2 字节三写基线/实际 vectored strict 追加、正常轮转与旧格式切换、open/verify。旧 v1 报告保持原 SHA，不拿格式和安全语义不同的样本冒充字节相同 A/B。报告 extra bytes、实际调用/进程 I/O、缓存/设备、分位数和区间。持久虚拟盘结果不代替真实 HDD、ARM64 性能或冷缓存认证；不因此启用 io_uring/Direct I/O 或改变 Raw/Off 默认。
