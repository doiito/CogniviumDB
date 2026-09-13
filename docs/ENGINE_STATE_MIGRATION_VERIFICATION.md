# Engine State 磁盘权威迁移验证记录

状态：ADR-0113 的设计、行为保持型领域拆分及首个对象安全读取端口完成；其余领域磁盘权威、完整资源治理与硬件认证仍开放。

日期：2026-09-13

## 已完成边界

组合根中的单体 `State` 已迁入 `engine/state/`，并按一致性与生命周期拆为 Knowledge、Semantic、Resource、Delivery、Catalog 五个数据所有权模块。生产、测试和基准调用点都显式选择领域；`engine.rs` 不再声明业务集合，降至 881 行，各新增文件为 7～29 行，继续满足单文件低于 3,000 行硬门禁。

本切片没有改变结构字段类型、默认值、锁、提交顺序、WAL/Storage 字节、恢复顺序、索引 watermark 或公开 API。它只建立后续逐域替换为 authority repository 的源码边界。因此没有伪造内存性能改进，也没有把现有全历史恢复标记为有界。

提交 `fbf5a49` 增加对象安全的 `AuthorityRepository` 与 `AuthorityReadSnapshot` 端口。Resource 点查、Resource 搜索的索引候选复核/有界权威扫描以及 Claim 当前/历史列表不再构造本地快照实现；它们只依赖 snapshot capability。首个本地 adapter 继续复用既有 MVCC object projection、固定 snapshot pin、closure 校验和有界最小逻辑 ID 保留，不引入第二套格式或旁路权威。

端口不暴露文件、页、BTree/HashMap 或 codec 类型。结果方法只返回单对象或 caller 给定 `limit` 的集合；Resource 过滤器是对象安全、不可保留的 `FnMut` 调用方能力。合同测试以独立空 Provider 经 `&dyn AuthorityRepository` 和 `Box<dyn AuthorityReadSnapshot>` 动态分派，证明替换实现不必依赖本地布局；本地 adapter 测试同时证明状态型过滤器、逻辑排序和结果上限。该切片只覆盖已经投影的 Resource/Claim，不能外推为所有 durable domain 已完成。

## 软件验证

- `cargo check --workspace --all-features`：通过。
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`：通过。
- `cargo test --workspace --all-features authority::tests`：通过；13 项覆盖端口对象安全/替换实现、本地有限扫描、快照 pin、历史迁移、覆盖/closure/object 损坏与存储落后 fail-closed。
- `cargo test --workspace --all-features`：通过；覆盖所有 workspace 单元、集成、进程故障、WAL/恢复包/checkpoint/backup、HTTP/SDK 和文档测试，需显式持久报告或旧 writer 的测试按既有约定 ignored。
- `scripts/check-architecture.sh`：通过；48 个受保护 handler 仍满足 pre-body 授权，依赖方向、安全核心和源码行数门禁通过。
- `scripts/check-formal-docs.sh`：通过。
- `git diff --check`：通过。
- `scripts/verify.sh`：在允许本机回环 HTTP 的环境完整通过；包含默认/all-features 测试、production build、Rust/Go/Java 8 SDK、C/C++ ABI、ASan/UBSan、发布/WAL/恢复包/backup 独立进程故障矩阵、固定旧 WAL writer，以及 Raw/Zstandard/LZ4 × auto/portable CRC 的服务 E2E。

因为此切片只改变 Rust 字段路径，没有新增算法、I/O、allocation 或持久格式，不执行性能 A/B；做无意义的 HDD 计时无法提供有效证据。后续每个磁盘 authority 领域迁移必须在 `/dev-data` 持久盘运行功能与 warm 对照，并在指定物理 HDD 上执行 cold/warm、并发干扰和恢复 RTO 门禁。

## 开放硬门禁

- 在现有 Resource/Claim 对象安全读取端口之上补齐 batch/history/range/stream sink 与其余 durable domain，继续禁止无界结果集合。
- 将 Observation、Evidence、Memory、语义文档/派生行、Audit、Outbox 与控制 Catalog 投影到现有 MVCC authority，并完成旧库幂等迁移。
- 查询复核、TTL、Outbox、索引 build/rebuild 和 verify 不再读取全历史 Engine 集合。
- record codec 在 decode 前提供 architecture-stable peak/retained plan；State 窗口和 compiled generation 由进程父预算治理，所有准入位于 WAL 前。
- 恢复只协调 storage watermark 之后的 tail，再从磁盘 bootstrap 有界 control window；超内存数据库可 open/query/write/checkpoint。
- 记录 heap ownership、RSS、page cache 与 cgroup peak；完成真实 HDD cold/warm、混合干扰、30 对性能与长稳。
- 当前提交在原生 Linux x86-64 与 ARM64 执行同一 correctness、故障、E2E、portable/auto CRC 和双向备份恢复门禁。远端原生 CI 仍受账户 Billing 限制，不能计为通过。

推送后的 GitHub Actions run `34744936164` 绑定提交 `d33bc3d3673c11f53e1fabd73d204b33575087cc`。`audit`、`quality-x86-64`、`quality-arm64` 均为零 steps，平台注释明确说明近期账户付款失败或消费额度不足；跨架构 job 因依赖项失败而 skipped。这是外部执行资源阻塞，不是测试失败，也不能作为原生双架构通过证据；恢复 Billing 后必须在同一提交重跑。

在上述门禁全部完成前，需求状态保持 Partial。尤其不能将“State 已模块化”解释为“State 已磁盘化”或“整库已达到超内存生产认证”。
