# ADR 0177：Engine Typed 分页 Authority 与全局结果顺序

- 状态：Implemented；物理 HDD 与双原生认证待完成
- 日期：2026-09-15
- 前置：[ADR-0171](0171-engine-authority-typed-scan-adapter.md)、[ADR-0176](0176-bounded-typed-scan-continuation.md)

## 问题

Engine typed adapter 当前一次收集固定 snapshot 的全部物理候选。候选数超过 metadata 父内存时会安全
回退，但即使查询只是 `COUNT` 或小 `LIMIT`，也不能以有界窗口继续，超内存知识空间会失去 typed HDD
剪枝收益。

更重要的是，authority 物理键是绑定 domain、tenant 和逻辑 ID 的摘要 ResourceID。它的字节顺序不是
Cypher 默认的逻辑 ID 顺序。当前无显式 `ORDER BY` 路径只物化最先遇到的 `SKIP+LIMIT` 个匹配行，
再对这个局部集合按逻辑 ID 排序；若物理摘要顺序与逻辑 ID 顺序不同，可能遗漏真正的全局最小行。
ADR-0176 的存储 token 因此只能推进物理候选，不能直接成为网络结果 token。

## 决策

### 两层顺序合同

Engine 在同一 `LocalTypedSnapshot` 上串联 `scan_page`，直到 storage continuation 为 `None`。每个窗口
继续完成当前 authority envelope、tenant、canonical identity、历史 closure、system/valid time、全部
谓词和 projection 复核；任何页失败都使整个 Engine 查询失败或从固定 authority 路径整体回退，不返回
部分结果。

结果层按查询语义独立处理：

- `COUNT`：只累计通过复核的行数，不保留结果行；
- 无显式 `ORDER BY`：维护容量 `skip + limit` 的逻辑 ID 最小集合，遍历全部候选后按逻辑 ID 输出；
- 有显式 `ORDER BY`：保留全部匹配投影，超过 `max_sort_rows` 立即失败，最终复用规范值比较、方向和
  逻辑 ID tie-break；
- storage page 为空但有 continuation 时必须继续；不能用结果行数推断 source 穷尽。

这保持既有 QueryResponse、Cypher `SKIP/LIMIT` 和排序结果，不新增 wire token。以后网络 continuation
必须绑定数据库身份、tenant、compiled/physical plan digest、snapshot、valid time、授权上下文、排序键、
tie-break、page limits和完整性认证，并为任意排序提供持久访问路径或受治理 spill；不能序列化
`TypedScanContinuation`。

### 窗口与资源规划

Engine 从 storage 配置和 metadata 父池计算页宽，起点不超过现有 256-row point batch。候选 admission
只按 K+1 slots、K+1 个最大 ResourceID和point引用scratch计算；`max_physical_candidates`仍是固定视图
的物理版本上限，用于保证相同 ID 多版本不会在页中间截断。authority/result/projector预留按单页，
而不是全库候选数。

每页 result/token 的 permit 在读取下一页前释放，仅保留 opaque token、Engine结果选择器及合并收据。
默认顺序选择器的行数严格不超过 `skip+limit`；显式排序不超过`max_sort_rows`；COUNT为零行驻留。全部
checked算术、deadline和`max_scan_rows`跨页累计，不能每页重置。

### 收据聚合

`TypedSnapshotScanReceipt`增加明确的跨页合并合同：

- source/候选/测试/匹配/跳过/物化工作量相加并饱和；
- candidate/result/continuation admission、retained、window capacity和projector memory取并发峰值；
- `has_more`反映最后合入页，不把中间页状态冒充最终状态；
- backend未知继续为`None`，不能与已知零混合。

Engine trace公开page数、带continuation页数、cursor跳过、early-stop、lookahead及continuation内存峰值；
旧客户端通过serde default兼容读取新增trace字段。

## 模块边界

- `storage-local/typed_scan/contract.rs`：通用分页收据合并，不依赖Engine；
- `engine/query/storage_typed/plan.rs`：页宽与内存计划；
- `engine/query/storage_typed/result.rs`：COUNT、逻辑ID Top-N和显式排序输入选择；
- `engine/query/storage_typed.rs`：固定snapshot串页编排、authority复核与错误原子性；
- `model.rs`：只增加可观测trace，不增加公开continuation字段。

所有文件保持3,000行以内；不把storage私有Manifest/group类型向Engine、HTTP、SDK或FFI泄漏。

## 验证门禁

1. 构造逻辑ID顺序与authority摘要键顺序相反/交错的数据；typed与authority fallback对默认顺序、
   `SKIP/LIMIT`、显式升降序及COUNT完全一致。
2. K=1、2、256，首/中/末/空匹配页、Delete、type switch、历史closure、跨Base/Run/delta及旧
   Manifest capability；串页无重复遗漏。
3. physical/ID/page/result/sort/scan/deadline精确边界、overflow、父内存竞争、页中I/O错误和token
   不匹配均无部分响应、无permit泄漏；允许的整体fallback结果与固定snapshot oracle一致。
4. trace跨页work总量与memory峰值语义逐字段验证；resident/source/backend未知语义不退化。
5. HTTP E2E、备份恢复/重启、全workspace all-targets/all-features、strict Clippy、production build、
   正式文档与架构门禁通过。
6. 三codec持久非tmpfs 30对验证大候选COUNT/小LIMIT不再因全候选内存回退，记录source/process I/O、
   CRC kernel和page开销；物理HDD cold/warm与原生x86-64/ARM64仍为发布硬门禁。

## 非目标

- 不改变authority物理键或现有磁盘格式；
- 不把摘要键顺序声明为逻辑结果顺序；
- 不以无限内存收集或不受治理临时文件规避排序；
- 不因warm虚拟盘结果启用新SIMD、`io_uring`、Direct I/O或改变codec默认。

## 实现与证据

实现提交 `d89c117` 将页计划和结果选择器从查询编排中拆出，并增加跨页收据/trace；`40ca617` 更新
持久基准的分页收据合同。300 行高位 `SKIP` 回归、全 workspace 测试、strict Clippy、production
全目标构建、正式文档和架构门禁均通过。4,096 行、8 租户、三 codec、七场景、每臂 30 样本的
持久虚拟 ext4 报告验证 2～5 页链、257 候选窗口、31,008 B retained 候选峰值和 305 B token 峰值，
且所有结果与内存 authority baseline 一致。完整边界及未关闭门禁见
[Engine Typed 分页验证](../ENGINE_TYPED_PAGINATION_VERIFICATION.md)。
