# ADR-0488：Paged Retention测试负载准入

- 日期：2026-10-12；状态：A隔离诊断与B实现/L2验收均通过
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

## A实施终态

证据根`target/verification/adr-0488-diagnosis/isolated.T5Cuyr4k`于
23:16:00 UTC启动，在full avg10/avg60连续三次0/0后，复用SHA匹配的0487
程序执行一次；1通过/0失败/0忽略、128过滤，harness 2.18秒，runner 3.036秒。

resident从`scope_start`到`first_replay`约10.2 ms，抵达时原期限剩余
989,806 us；external约41.1 ms，剩余958,890 us。两者随后在同一第5次scan
等到剩余为0，publication均返回`IO_OPERATION_DEADLINE`，source_calls=5；
resident/external恢复均完成，原operation收据没有续期。该结果证明0487失败
是完整harness负载下的注入点竞态，并授权按B实施；不改变0487失败终态。

runner、stage journal、stdout/stderr及全部证据哈希见
[诊断记录](../PAGED_RETENTION_TEST_ADMISSION_DIAGNOSIS.md)和
[结构化证据](../evidence/paged-retention-test-admission-diagnosis-0488.json)。

## B实施终态

实现`4c5849af`在`retention-paged`测试构建内新增81行共通准入模块，以
`cognivium-testkit::ConcurrencyGate`建立容量1、最多64个等待者、最长等待
600秒的FIFO域。`Fixture`把permit放在物理资源字段之后，使store、scratch和
临时目录先销毁、permit最后释放；独立external/resident/publication测试则在
最外层生命周期取得一次。依赖仅为dev-dependency，生产依赖图、deadline、
数据样本、资源帽及默认libtest并发均未改变。

原精确测试以原1秒期限1通过/0失败；默认并发全库一次取得129单元测试和2个
契约测试通过/0失败。日志含129次admit和129次release，ticket严格为0～128，
覆盖35个唯一测试线程；65次竞争，peak active固定为1、peak waiting为31，
无超时、queue full或release snapshot错误。测试开始时主机I/O PSI full
avg10/avg60已为28.43%/17.12%，结束时为61.07%/60.68%，原截止时间测试仍
通过，证明crate内并发物理构建干扰已经按设计隔离。

testkit 41项、整仓all-target/all-feature strict Clippy、固定GCC 14.2.0的
ARM64全工作区交叉检查、架构/3000行/Rust 1.98.1/API授权及正式文档门禁均
通过。完整记录见[验证记录](../PAGED_RETENTION_TEST_LOAD_ADMISSION_VERIFICATION.md)
和[结构化证据](../evidence/paged-retention-test-load-admission-0488.json)。该L2
结果授权设计新完整L3，但不改写0487失败、不得拼接旧阶段，也不关闭任何物理
HDD、原生双架构、性能、安全或长稳N门禁；`execution_ready=false`。
