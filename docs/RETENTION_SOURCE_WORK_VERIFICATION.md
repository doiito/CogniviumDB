# Retention 固定源累计扫描工作验证

- 日期：2026-10-07
- 先行设计：ADR-0396 680dc2a4，期限收紧语义26a5c55d
- 实现：d19ae33b，独立分支feat/retention-runtime-spi；本次专项时尚未合入主线
- 状态：下层176项、真实Engine相关27项与严格/交叉门禁通过；不是完整workspace或生产认证

## 1. 交付与边界

TypeScanOptions和TypeScanBudget复用SharedResourceBudget，不新建独立计数器。LocalSnapshot
直接转发至原Base/Run/Delta合并，唯一类型快路径保留。输入固定后，在游标创建前一次准入
所有物理行及每个源槽，覆盖历史、删除、非匹配类型、批预取和空源；提前停止或失败不退还。
这是一种保守整次扫描准入，不是实际访问行数、CPU时间或物理I/O；后两者仍须另行治理。

Authority预算端口默认拒绝，不以旧无预算方法降级。固定Retention源捕获强制绑定同一父池
和原deadline，coverage点查另收一个工作单位；profile、融合Resource遍历和各表排序重放
共享账本。后续deadline只能收紧，不能延长原期限；每个游标推进、materialize/visitor边界
检查期限，不承诺中断正在执行的单个同步文件系统调用或解码操作。

源预算耗尽保留BUDGET_EXCEEDED，不错误标为authority数据损坏。无生产调用者的旧Evidence
无预算端口已移除，没有增加dead-code豁免。无新依赖、无持久格式或算法注册表兼容层。

## 2. 真实覆盖

- storage-api默认provider明确拒绝有预算扫描，账本和visitor均未执行。
- 纯Delta历史/删除/非匹配、空输入、恰好/不足、重复扫描、错误/提前停止、期限漂移与
  到期测试；混合Base/Run/Delta输出与原MVCC oracle逐行一致，唯一类型快路径服从相同准入。
- 源捕获前拒绝外部父池、期限不匹配和零额度，内存最终归零；默认Authority provider拒绝。
- 实际Database三次Resource历史更新且零Retention输出：纯驻留与checkpoint后两种路径
  都会消耗源工作；纯驻留路径整个I/O收据为零，证明不能以物理I/O预算替代扫描工作限制。
- scan_all相对一次Schedule源扫描恰好消耗三份源准入：Resource融合一次，Evidence/Claim
  各一次；源克隆和profile后的重放不刷新额度，最后owner释放后父池归零。
- 原四表Engine构建测试证明profile和实际排序重放继续消耗同一账本。仅够capture+profile
  的预算在publish阶段返回BUDGET_EXCEEDED，最终artifact不存在；充分预算路径仍能发布、
  最终重开、scrub、catch-up、安装与复用，原10秒/512 MiB限制未改变。

## 3. 源码绑定与原始失败

独立持久目录target/verification/adr-0396/保存命令、源码/patch、实际Cargo JSON产物摘要：

| 证据目录 | 实际终态 |
|---|---|
| lower.XsAapG | storage-api 3、storage-delta 31、storage-local 142项通过；严格Clippy因旧Evidence端口无调用于15:28:45 UTC退出101；后续未执行 |
| checked.kj2Y0G | 新增构建反例缺少trait作用域，Clippy于15:33:43 UTC退出101；补为显式trait调用，不修改合同 |
| verified.fnQyZk | 静态/严格Clippy及176项下层回归通过；Engine 26通过/1失败，新增无到期Artifact夹具未同时清空retention_class，15:42:00 UTC退出101；生产输入校验正确，未放宽 |
| engine.cRnJKz | 修正夹具的成对字段和显式版本；27项Engine测试7.51秒通过，全workspace严格Clippy、固定GCC ARM64交叉、fmt和工具门禁通过，15:45:42 UTC COMPLETE / TERMINAL exit=0 |

最后回填前复核engine.cRnJKz完整源码摘要、实际Engine产物和verified.fnQyZk下层产物。
三个storage crate源码及测试摘要与后者完全一致；最新Engine夹具改动不移记为旧整链成功。
下层176项与Engine27项分别记账，合计203项专项，不是完整workspace测试。架构/正式文档
门禁在提交前再次通过。受测Engine SHA256：
79264ed65c8b938e975506e94107007b62ad7ec40ace8cb099d42e5625f82a69。

Rust1.98.1、GCC14.2.0和原ARM64 musl链、分支独占target、持久ext4/TMPDIR、8 GiB容量线
保持不变；新增最大文件236行。没有性能采样与编译并行，也没有将功能时间当作吞吐测量。

## 4. 未关闭要求与下一项

公开build必须强制绑定源工作、物理I/O、校验和内存，内部能力不等于HTTP/SDK/MCP完整
生命周期。投影展开/排序CPU累计量、耗尽清理恢复、Ready前恢复、历史父预算和共享lease
仍待完成。原生ARM64、物理HDD、性能/真实模型、安全和长稳门禁未关闭。

清理路径只读审查另发现：artifact staging在检查目录项上限前先collect整个read_dir，
并把全部枚举算成一次metadata操作。下一步必须先设计有界且父内存收费的枚举，保持
完整校验后才删除、只处理自身namespace、禁止预算耗尽时无界清理，再补耗尽恢复矩阵。
原external-sort已有分块/两遍reconcile可作共通能力梳理，不能把已有能力当作新矩阵已通过。

2026-10-08回填：主线8a7559d4按INTEGRATION_0395_VERIFICATION完成独立整链，
17:04:10 UTC退出0，受测源码没有本分支新增功能。上述下一步已按ADR-0397先设计再
实现9f2e64ea；有界目录与同步耗尽清理恢复323项专项通过，见
[验证记录](BOUNDED_DIRECTORY_RECOVERY_VERIFICATION.md)。递归删除内部进程终止/断电、
公开控制强制预算与其他生产门禁继续开放。完整生产目标未完成，execution_ready=false。

2026-10-08集成回填：按c3ab4855先行计划将ADR-0396～0398合入主线；ADR-0398另行
覆盖逐成员治理及真实进程终止恢复，真实设备断电仍开放。新完整组合独立待验，见
[集成记录](INTEGRATION_0399_VERIFICATION.md)，不将本报告203项专项记作整链通过。
