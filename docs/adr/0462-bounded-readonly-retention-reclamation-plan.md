# ADR-0462：有界只读 Retention 回收计划及共通物理可用性探测

- 日期：2026-10-11；状态：原生单元实施并通过专项L1/L2，完整产品未验收
- 基线：6e10ef58；完整ADR-0387、原生产目标与硬门禁保持不变

## 计划与范围

0461已交付原生显式Retired回收/Failed废弃，但使用者尚缺执行前的有界
计划。先设计/旧公共surface反例，再实现provider-neutral DTO、共通Store
只读探测和原生plan_retention_reclamation，定向L1后一次相关L2，记录推送。
随后另一个单元接HTTP三入口、五SDK和显式MCP；本单元不声称这些已完成，
也不以选择更易测的接口替代原完整生命周期目标。独立catch-up仍需交付。

## 计划语义与公共合同

计划是非耐久的advisory观察，不获取可逃逸的claim，不写WAL/文件/审计或
隔离，不保证执行时可用。实际终态入口仍重新复核原CAS、全部状态/grace和
全批exclusive claim。只有可信system管理scope可调用；只读副本也可规划。

RetentionReclamationPlanRequest明确operation（复用终态kind）、
minimum_retired_commits（默认1且>=1；Failed要求保持1）、opaque continuation
JSON、limit（默认64，1..256）、maximum_examined（默认256，1..4096）、
maximum_output_bytes（默认32KiB，4..128KiB）与既有inspection limits。
字段严格拒绝未知/重复/非法整数；不接受path、digest、当前head或人为CAS。
请求limits只能收紧服务端。caller/request绝对deadline取min，不阶段重置。

返回借用rows的non-Clone内存owner：operation、目录revision、首次observed_head、
minimum_retired_commits、examined、rows、continuation；本次真实I/O另提供
io()。每行仅generation/state/retired_at/artifact_bytes与disposition：
Eligible、Busy、GracePending、IncompatibleLifecycle，不泄漏config/proof/path。
扫描包含每个被检查代际，非目标状态也解释原因；返回数/检查数/编码上界
各自有限。空库返回空页不制造提交。unbound Failed可Eligible，Retired必须
满足现有状态机的binding前提，缺失真实制品或绑定冲突失败关闭，不猜可回收。

目录页复用Catalog.page(state=None)，不records()/全历史复制。行上界256字节、
envelope保守2048字节，按输出帽先求容量；中间metadata页及最终rows分别
付费。先按状态/冻结head-grace筛选，再通过新增try_visit_selected_bindings
借用有界binding并在已付费工作区克隆摘要；不克隆config、不在Catalog锁内I/O。
该try接口与旧阻塞接口共享验证/visitor实现，旧消费者保持原行为。

## 分页与一致性

新continuation包含现有已认证Catalog cursor和首次observed_head；嵌套两层
均严格serde，长度最多既有512字节（最大字段编码测试已证明）。MAC scope域分离后绑定可信manage
身份、operation、minimum_retired_commits、首次head。原cursor继续绑定
epoch/revision/after/state=None；不能把普通目录token当作计划token。
跨页可收紧/改变页大小，但不能改变策略/身份或篡改head。普通业务提交不
改变目录revision，续页继续用原head计算grace；目录变化或重启则明确冲突。
first head只能服务端短try-state读取，最后再检查目录revision（包括末页
无token），不将不同目录快照混为一个成功计划。不持commit/state锁做I/O。
首次head与revision在同一短state guard内观察；分页开始后若revision改变，
在宽限分类之前返回冲突，不把新retired_at>旧head误报为数据损坏。独立
snapshot helper的真实目录交错用例复用生产page路径验证该边界。

## 共通物理SPI及只读边界

ArtifactStore新增probe_reclamation(key,expected_manifest,原ResourceBudget)，
返回Available/Busy。默认明确UNSUPPORTED，不能退回contains/Arc计数或
伪造Available。返回的是瞬时观察，不是claim、scrub或删除证明。

Local实现使用已有generation目录inode锁机制：在父内存/原候选预算准入后，
对真实目录做非排队exclusive内核锁探测；Busy立刻返回。成功期间复核
opened/named inode、用共通bound_manifest验证原key/digest/manifest shape，
随后释放全部FD/锁/内存。禁止调用require_writable、capture_write_operation、
quarantine或返回GenerationProtection删除能力；不创建锁文件/目录。
只读exclusive探测仅暂时阻止合作读者进入，并不改变文件内容/命名空间。
不验证payload健康；真正冷scrub仍须读全部字节。

实现复核补充：Manifest读取后再比对锁FD与命名路径inode，避免在该观察窗口
内路径被非合作方替换却返回Available；只新增两次受原帽治理的metadata检查。
25项分页夹具按原building<=16限制逐项register→Failed，保留原25个样本，
不放宽服务配置；原42d724e7失败留存，修复后只先重验该反例和受影响probe。

抽取GenerationProtection已有开目录/try-lock/inode复核到共通内部函数，
原shared/exclusive真实guard逻辑与capture_write_operation前置保持不变。
probe使用该内部函数与普通read-only governor，不构造可quarantine的guard。
Manifest解析/路径/摘要工作费在I/O前付给原Store父池；一次scoped read-only
设备观察域贯穿所有probes，metadata/data和caller budget累计不补充。
计划不拿昂贵build permit、无忙轮询；错误释放全部父费/短暂锁。

已有scrub/terminal的configured limits检查和scoped observer构造抽到现有
inspection共通模块，保留各调用方原InvalidInput错误及原期限；plan复用它们，
不复制第三份限额逻辑。相关scrub/terminal纳入本轮control L2。

## 模块与验证卡

control API独立reclamation_plan模块；Engine独立plan/receipt/cursor/tests；
index API枚举/port及Local reclamation_probe模块；共通锁仍在generation_lock。
各源文件保持<3000行，不往engine.rs塞算法、不改持久格式/依赖/默认策略。

L1：真实旧public surface缺失；DTO严格JSON/上下界/max u64/行与envelope
上界；未知Store fail closed且零预算消耗；实际Local无pin/独立Store与
独立进程pin/释放、wrong binding/symlink/missing/只读/父费/候选/逻辑/设备/
metadata/deadline拒绝及释放；真实原生混合生命周期/两操作/grace/空页、
页帽与全扫描进度、scope/策略/head/token篡改/普通业务继续/目录变化/重启
失效、owner析构、commit忙仍可规划；文件/WAL/审计/原active不变。

L2因共通锁/公共SPI变化升级：index API及Local实际锁/probe/reclamation与
range/read-pin消费者、Catalog crate、root plan/control/runtime及物理回收/
债务相关模块；paged直接消费者原默认并发、原三HTTP普通服务、受影响
strict/default、原ARM64 cross/static。实际case/ignored/进程子场景去重。
已经变动的共通锁不以旧成功代替新验证；未变SDK和全18项/完整workspace
软件链/production留稳定L3。只有不影响行为的测试/文档修正才按差异续跑。
新HTTP/SDK接线另触发合同及新入口E2E，不拿原三HTTP冒充新plan E2E。

沿用Rust1.98.1/GCC14.2.0/原交叉链、jobs2/incremental0、持久ext4 TMPDIR及
8GiB容量保护。验收前冻结HEAD/源码/runner；失败保留具体终态，只续受影响
阶段，不改期限/cap/并发/样本，不专门清盘/上云。旧paged慢尾、双原生/
物理HDD、性能/安全/长稳及所有完整生产门禁仍开放，execution_ready=false。

## 实施结果

先行e21143f2/旧surface反例8cdf1568，实施42d724e7/2d06323e/56c915ee。
最终候选冻结验收及普通daemon直接消费者三HTTP均通过：698不同case
（17新/681相关）、14项ignored不计；strict/default/原ARM64 cross/static通过。
原夹具失败保留，25样本及building<=16均未放宽；head/revision交错先复核
目录再分类grace。编译与实际harness分别记账，详见
[验证记录](../RETENTION_RECLAMATION_PLAN_VERIFICATION.md)。
后续HTTP三入口/五SDK/MCP与独立catch-up另实施，历史慢尾、稳定L3/全部N
仍开放；未合主线/未发布，不能以本原生单元替代完整ADR-0387或生产认证。
