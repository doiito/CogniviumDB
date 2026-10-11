# ADR-0488：Paged Retention测试负载准入

- 日期：2026-10-12；状态：先行设计，尚未诊断或实施
- 输入：ADR-0487 workspace唯一失败及冻结程序`01b477fa...1076c5`
- 原则：保持生产deadline与默认libtest并发，消除test-only注入点的负载竞态

## 失败模型

失败测试的目标不是证明1秒性能，而是证明publication replay已经产生可恢复
债务后，原I/O operation deadline到期不会被recovery续期。测试先profile四表，
创建1秒deadline，然后预期第5次source scan开始replay并在该scan内等到期限
过期。0487中产品在第5次scan前已正确返回`IO_OPERATION_DEADLINE`，调用数仍为
4；因此失败的是“必须先抵达注入点”的测试前提，不是期限、错误分类或数据语义。

## A：冻结程序隔离诊断

等待稳定压力准入后，复用0487实际程序
`cognivium_retention_paged-381f263b10139c00`，严格校验SHA-256
`01b477fa6eb6df874f93260faf78b0d03003c864d7b08036da49bba12e1076c5`。
设置既有test-only `COGNIVIUM_RETENTION_STAGE_TRACE=1`，以`--exact --nocapture`
完整运行该测试一次；使用持久ext4 TMPDIR、8 GiB capacity guard，不重编译、
不改期限、不逐variant过滤。记录resident/external的`scope_start`、`first_replay`、
`replay_wait_expired`、`publication_return`与recovery收据。

若隔离仍在注入点前失败，停止并按路径性能诊断；若两variant均在原1秒内抵达
第5次scan并得到原期限错误，则确认是harness并发负载竞态，进入B。

## B：crate内共通test-only准入

复用`cognivium-testkit::ConcurrencyGate`，在`retention-paged`仅测试构建中建立
一个FIFO、有界等待、RAII释放、失败关闭的物理构建准入域。先盘点所有真实
临时目录、`ScratchRoot`、`LocalArtifactStore`和external generation构建测试，
在最外层测试/fixture生命周期取得permit；禁止在同一调用链嵌套取得。初始
容量取1、最大等待者64、最长等待600秒，以保证1秒注入测试不与本crate其他
真实构建重叠。普通纯内存codec/query测试不进入该域。

每次准入输出ticket、contended、active/waiting及峰值，便于证明覆盖；不得改
生产代码、1秒测试deadline、测试样本、libtest默认线程或`#[ignore]`。新增
dev-dependency不进入production依赖图。若盘点发现无法证明所有竞争者受同一域
覆盖，则不实施半套gate，改为后续专门的可注入单调时钟设计；不简单把1秒改大。

## 验收

实施前后先跑原精确测试；再默认并发运行`cognivium-retention-paged`全库，要求
129通过/0失败并核对准入日志覆盖与peak active=1；随后strict Clippy、testkit
回归、原ARM64交叉与架构/正式文档门禁。只有相关L2稳定后才能设计新完整L3，
0487不能续接。所有N门禁和`execution_ready=false`不变。
