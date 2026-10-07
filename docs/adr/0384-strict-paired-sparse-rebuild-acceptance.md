# ADR 0384：严格配对的稀疏重建验收

- 状态：Partial / artifact-bound real-model entry implemented and admission/functionally tested; real model paired experiments and performance gates pending
- 日期：2026-10-07
- 前置：ADR-0382的单次pilot通过，但两臂bundle部署路径不同；ADR-0383容量保护已实现

## 不变的验收目标

正式性能比较保留head1495/gen2备份、256条、60秒generation期限、4 GiB父内存及模型/线程/batch。
每对只准备一次经过原pin验证的私有模型bundle，两臂使用同一路径、相同native/model/pipeline；
分别恢复数据库，创建各自会话与投影缓存。对照仍是disabled和recovery-populated，不能当作
enabled全冷场景。原始两个独立测试和历史失败保留，新夹具不删除或弱化其断言。

## 模块设计与先后顺序

1. 新增纯Rust配对计划模块：Pilot只允许1至4对，Formal只允许30至128对，显式模式和数量；
   顺序AB/BA交替，索引越界拒绝。收据汇总拒绝缺臂、重复、乱序、身份混用及失败被成功覆盖。
   模块不依赖模型/数据库/文件系统，算法合同可用同一Rust/GCC工具链独立小规模测试。
2. 稀疏配对配置模块冻结两份LearnedSparseConfigDocument，除document_reuse外逐字段严格相等；
   验证两份完整摘要确实不同。bundle/native路径、provider字节、内存/期限、线程/session等任何
   额外差异都拒绝。外层RuntimeRoots允许不同并独立记录；不把配置摘要伪造为同一个值。
3. 单臂执行模块复用固定重建的源校验、active generation2/provider、verify不增加推理、
   generation3/commit1496、完整256条和启用臂实际命中证明；操作计时只覆盖原build调用。
   Restore/Open/SourceVerify/Build/ResultVerify/Close分别为明确阶段；错误输出稳定码，保留
   已完成阶段、wall与推理/外排计数。即使A失败也运行B，最终整组失败；panic单独记为失败，
   不把panic或缺失的结果转换为成功。失败pair现场保留，成功pair由其专属TempDir回收。
4. 每臂必须验证资源生命周期。Database现有公开metrics只能观察关闭前，不能证明关闭后归零。
   在hdd-benchmark特性下提供只读Database资源观察句柄，仅克隆现有账本、不持有Database、
   模型、缓存或任何reservation；不暴露增加预算、申请permit或清空缓存的能力。
   drop Database后从同一账本检查retained used、I/O in-flight/queued、容量reserved全部归零。
   默认服务不编译该测试观察入口；故障/关闭/最后owner归还需独立单元测试。
   细化：不可直接克隆ResourceGovernor，因其I/O句柄可携带操作观察器的内存预留。
   复用DeviceIoGovernor的全局计数状态，新增只读SnapshotObserver，不持有操作观察器或permit。
   内存句柄若本身或任意祖先为prepaid则拒绝准入，防止延长赞助reservation生命周期；
   该限制适用于基准观察入口，不更改数据库的正常内存/设备准入或热路径。
5. 两臂收据包含pair序号/顺序、模式、source snapshot、两份配置摘要、模型/pipeline/native身份、
   原60秒/4 GiB、缓存状态、各阶段结果与关闭后资源证据。系列头绑定源码/dirty、实际测试程序
   SHA256、profile及架构。缺身份/配置漂移/原断言失败均不能计算正式统计或关闭门禁。

## 验证计划与容量边界

先验证纯计划的上下限/顺序/重复和漏样本/失败保留，配置逐字段漂移与只读observer生命周期；
再显式真实模型pilot验证共享bundle、独立恢复、失败保留和收据；最后至少30对AB/BA。
数据库回归、完整workspace/all-target/all-feature、严格Clippy、production、SDK/ABI/HTTP/E2E
仍必须重新验收；脚本使用ADR-0383容量保护，CARGO_INCREMENTAL=0，固定Rust1.98.1/GCC14.2.0。
磁盘低于大型构建安全线时不运行大型Cargo构建，不清理未经授权的共享缓存；小规模纯计划
测试不链接数据库或模型、不得冒充完整集成通过。未编译或未实跑的实现明确标记待验证。
正式发布仍需原生ARM64/互换、物理HDD、领域质量、RSS/P99/长稳/安全证据；execution_ready=false。

首轮6e5e9fe6实现准入和资源观察基础模块，不把它们当作完整配对执行器。纯计划独立Rust测试和资源治理
小crate测试已在有界空间内执行；Engine/soak的配置与生命周期各3项在tmpfs功能夹具通过，
全workspace严格Clippy和固定GCC ARM64交叉通过，不是持久介质/性能证据。
该轮尚缺单臂执行/系列收据接线；后续实现进度见下，不以小测试代替真实模型pilot和正式30对。

## 执行器细化（接线前）

整个series共用一个私有、完整pin校验的bundle，随后只读使用；因此每对两臂和不同pair之间
都没有bundle路径漂移。每臂仍独立恢复Database、新建native session和结果缓存，Engine逐臂
重新校验bundle。准备副本次数从每对一次降至每系列一次，不改变原build计时窗口；不宣称OS冷缓存。
共通配置摘要因而可以贯穿整组，真实两臂摘要仍不同，不伪造统一运行配置摘要。

单臂、收据、绑定/准入、系列驱动和日志分别独立模块，旧两个固定备份用例不改写。
系列冻结有界解析的源Manifest，以每臂seed_verified_snapshot返回的完整验证Manifest严格比对，
复用已有copy/readback证明，不为收据额外全量扫描备份。源head必须1495，结果256条/gen3/commit1496。

阶段错误和panic保留已完成阶段、返回时长、前后工作计数及关闭账本；panic无完整build返回计时
则记unknown，不把unwind/销毁时间冒充build耗时。普通单臂失败仍执行另一臂；全局容量不足、
证据写入失败或身份绑定失败属于series基础设施失败，必须停止并保留现场，不能继续无证据采样。
任一未观测/非零关闭资源、缺臂/重复/乱序/混合身份、错误或不完整summary都不算成功。

报告使用create-new私有JSONL、有界单帧/总量，每条完整记录flush/sync后才能推进账本。
最终summary只说明本次采样是否完整/成功；即使30对通过也不自动给出P95/P99/SLA生产认证。
成功pair的专属临时数据库目录可回收，失败pair和共享bundle由series所有者共同保留；
报告位于独立用户指定测试根，不被fixture析构删除。准备失败无已完成pair，明确记setup失败。

入口脚本显式使用production Cargo实际测试产物、固定源码和SHA256，设置进程级遥测隐私开关；
真实模型根/备份/报告拒绝tmpfs，8 GiB容量保护覆盖数据和构建目录。Formal必须至少30对且
是优化构建；profile来自成功Cargo入口的记录，与程序实际SHA256交叉绑定，不能单凭环境变量证明。
单元与故障控制测试可在tmpfs上做功能验证，但不关闭真实模型/持久介质/完整组合门禁。

## 后续实现边界（9f1591b3）

单臂执行、收据类型、共通断言、JSONL发布及系列控制已经拆为独立模块。
复用现有恢复/打开/build/verify API与同一只读observer，保持原60秒/4 GiB和256条断言。
普通失败继续另一臂，基础设施失败停止；实际返回的build耗时和诊断/关闭错误分别保留。
每帧128 KiB、整组16 MiB，create-new/0600、父目录sync及write/flush/sync后推进账本；
未观测关闭资源、丢臂/错序/身份漂移、任何阶段失败均不产生all-pass。
系列拥有者在失败时同时保留共享bundle父目录和失败pair，只有成功pair允许自身回收。

源码9f1591b3的16项新增功能/故障测试、3项原配置与3项共通计划、全workspace严格Clippy、
固定GCC ARM64全目标/特性交叉及静态门禁通过，均在tmpfs中，只是控制/功能证据。
其中真实Database仅验证恢复与所有权边界；成功系列使用显式合成计数，没有执行真实模型。
9f1591b3时源Manifest的有界冻结、完整模型/源码/实际产物SHA256身份绑定、持久根/容量准入和真实入口
仍未接通。后续按下述先行设计以85a65442/0e325e36补齐，真实pilot、至少30对和完整生产门禁仍开放。

## 真实入口接线细化（实施前）

入口采用独立launcher与Rust准入/执行模块。launcher只负责本地编译、产物证明和进程环境，
不参与模型推理；数据库、源身份、两臂配置、目录与采样逻辑仍为Rust。共通Cargo流解析器
保留原有路径接口，新增结构化产物证据接口，只有完整build-finished与Cargo进程均成功后
才能发布artifact证明。两种模式都使用production优化test harness；记录test=true，不冒充
panic-abort服务二进制。编译OPT_LEVEL由build.rs冻结，与Cargo报告及实际执行文件SHA256核对。

编译前后要求已跟踪文件无工作区/暂存改动，并复核同一git HEAD；设置已有源码revision/dirty
构建元数据。未跟踪文件不读取内容，记录dirty及有界status摘要，不把dirty工作树称为干净性能认证。
这属于受信本地构建证据，不是签名供应链证明，也不能抵御恶意本机管理员或并发改写后恢复源码。

assets/data/backup/report父目录必须显式、规范绝对路径且非tmpfs/ramfs；build/TMPDIR也显式绑定。
8 GiB保护覆盖实际根及构建临时目录，报告用独立私有新目录。Rust入口再次验证根、device/inode、
容量、native架构、遥测隐私和编译/实际产物，不能只相信launcher环境声明。每阶段重查根容量；
Close仍执行资源观测。阶段内由ADR-0383进程组保护采样，骤降或强杀可能留下无最终summary的报告，
此时必须失败，不能通过重新启动覆盖原报告。真实入口没有volatile或降低空间门槛的开关。

入口显式选择当前原生GNU target，不依赖继承的CARGO_BUILD_TARGET；拒绝环境中的Rust flags、
profile覆盖和编译器wrapper，避免把被覆盖的构建误记为production配置。系统工具和Cargo配置
仍属于受信构建环境；本地记录不等于对任意隐藏配置或恶意工具链的独立认证。

备份元数据解析下沉为backup-local共通有界验证接口，复用现有格式/键/长度/摘要语法准入；
冻结canonical Manifest摘要不等于验证文件内容。每臂seed_verified_snapshot验证并返回Manifest后
与冻结值严格比较，复用其复制/读回证明；不重复扫描源数据。元数据解析新增测试并复验现有backup合同。

先持久化launch/artifact和setup状态，再准备一次私有pin校验bundle；有Fixture之后即受保留guard
保护，配置/报告失败不得触发共享bundle误删。系列provenance包含完整两份配置、模型/native身份、
冻结源Manifest身份、编译证据、根设备及非认证声明，使用有界canonical JSON摘要绑定全部收据。
provenance必须在首臂前同步完成；准备失败独立记录且没有完成样本。每臂新Database/session/cache，
保留原两项固定备份测试。测试先覆盖准入负例/预算/身份/失败保留，再做真实pilot和至少30对。

## 入口实现与当前验收

85a65442实现共通备份元数据解析、Cargo详细产物证据、编译优化元数据、Rust独立准入与真实入口；
0e325e36显式绑定native target并拒绝环境profile/flags/wrapper覆盖。单次bundle、完整配置/源/模型/
native/源码/产物/根身份在第一臂前同步，setup失败和退出0但缺完整summary均不能成功。
备份组件18项、配对相关26项、工具门禁、严格Clippy/ARM64交叉/静态门禁及tmpfs完整soak95项/6忽略
通过，仍不是持久介质或真实模型证据。实际入口因SPARSE_PAIR_CAPACITY退出2、没有启动编译或模型。
完整记录、使用前提和未关闭项见[配对验证](../SPARSE_PAIRED_ACCEPTANCE_VERIFICATION.md)。
