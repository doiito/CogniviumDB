# ADR-0401：Retention候选按真实生命周期验证与共享预算打开

- 日期：2026-10-08
- 状态：Implemented / 1b87e2dc；230项专项及严格/交叉门禁通过，已随0149b599合入；新完整组合待验
- 基线：3dc95d0c；ADR-0387/0390/0394公开代际控制的必要前置

## 1. 已核实缺口与交付顺序

engine/retention_runtime/open.rs只有open_active_candidate，验证要求Active及activated_at。
Ready激活准备、Retired回滚准备和独立scrub不能调用它；把记录临时改为Active会丢失
实际生命周期证据。现有Catalog validate_record对Active/Retired只检查artifact存在，
不能单独证明时序、authority、capability及publication绑定完整。

先提交本设计，再增加Catalog层可复用且只读的openability合同；Engine核心统一准备、
实际FullArtifact打开及连续authority catch-up，Active启动仍经过严格Active入口。
先做真实Ready/Retired、坏状态零I/O、调用方预算和原Active回归，最后严格/交叉验收。
主线3dc95d0c完整链在独立target执行；此分支单独开发，不改主线冻结源码和文档。

本步是完整register/build/activate/rollback/catch-up/scrub/reclaim控制面的依赖，不将
候选SPI记为HTTP/SDK/MCP或完整公开生命周期完成。后续控制面仍必须复核Catalog修订、
实际read lease、短提交锁和控制提交自身的verified_through。

## 2. Catalog共通验证合同

retention-catalog新增独立open_record模块，公开非wire的RetentionOpenState三态类型
Ready/Active/Retired及RetentionGenerationRecord::validate_for_open(expected, durable_head)。
只借用记录，不修改Catalog、不clone config、不构造伪Active，不序列化候选角色。
复用现有validate_record/validate_ready及digest算法，新增检查不复制算法实现。

所有角色都要求实际record.state与expected完全相同；Building/Failed/Reclaimed不能
打开。合法descriptor/config、production capabilities、base_seq=target_seq=authority.head、
publishable FullArtifact报告、非零total_bytes、规范Manifest/publication digest、无failure/
reclaimed_at、base<=delta<=固定durable_head必须在工厂及制品I/O前成立。

Ready严格复用validate_ready：没有activation/retirement时间，不新增假证明。
Active要求activated_at=watermark.delta_seq、base<=activated_at<=head且retired_at=None。
Retired保留原activated_at=旧delta水位，要求activated_at<retired_at<=head；不能拿
retirement提交当作已catch-up的delta水位。回滚后的新activation继续使用Catalog原语。
方法证明结构及角色可打开，不证明该clone仍是当前Catalog记录或绑定的文件真实存在；
这些分别由上层修订复核及原实际artifact/provider验证负责。

## 3. Engine模块与资源边界

open.rs保留Active专用包装，新增共通open_candidate。请求上下文含record、expected
角色、固定durable_head及配置；Store、AuthorityRepository、FactoryRegistry仍为SPI。
调用方传入同一个&mut ResourceBudget；核心不创建新budget、不补充候选/I/O额度、不
刷新原deadline，prepare_open、FullArtifact与catch-up使用该原deadline及账本。
调用方剩余预算不得超过config固定上界，deadline不得是unbounded或超过config最大
timeout；不因为候选被部分打开而恢复已经消费的费用。

Active包装保持原默认cap及配置验证，创建原启动预算后委托共通核心；生产runtime安装
继续只接受严格Active记录，不因增加Ready/Retired能力自动安装、切换或提交候选。
核心返回原catalog_record原样、固定head、实际provider、完整验证及catch-up报告。
打开或追平失败释放实际实例/原父链费用；已消费的工作预算不回滚，Catalog/WAL不变。
原DeviceIo治理与外层请求I/O作用域保留；本步不冒充公开控制面强制I/O准入已完成。

## 4. 验证与可复用夹具

1. Catalog真实publish/activate/replace/rollback产生的Ready/Active/Retired记录接受正确角色；
   错角色、不可打开状态、错误时序及每个绑定/上界反例拒绝，记录和统计完全不变。
2. 实际持久四表制品及连续权威历史：Ready打开后仍Ready、没有activation，Retired打开
   后仍Retired且保留原activation/retirement时间；实际FullArtifact+catch-up到固定head。
   不以fake provider、仅改state或手工伪造Active作为成功证据。
3. 实际工厂和Store证明坏生命周期/超额或过期请求在制品metadata前拒绝；零候选/I/O
   准入失败不提交或安装，工作预算不刷新；完整打开消费原同一账本，释放费用归零。
4. 启动Active、幂等、Retention delta/构建/backup/资源回归；原Rust1.98.1/GCC14.2.0/
   ARM64链及独占分支target、持久TMPDIR、8 GiB门禁。先静态、组件与Engine专项，再
   全workspace严格Clippy及ARM64交叉；新组合另独立全量重验。
5. Catalog验证/Engine候选/夹具各独立模块，源文件不超过3000行；未证明性能收益，
   不改变算法/压缩/默认cap，不把专项或交叉当成全产品、原生ARM64或物理HDD认证。

共通artifact lease/原子reclaim、Ready前WAL恢复/历史父预算、公开控制及quarantine树
清理、真实模型/质量/RSS/P99、配对性能、双原生/互换、物理HDD/断电、安全与长稳
继续独立推进；原始方案的所有功能目标不变，production-complete execution_ready=false。

## 5. 首轮实际失败与观测细化

checked.C4bK7SPf组件156项通过，Engine夹具回调漏包装Result，04:05:33 UTC编译退出101；
原源码/新文件归档/命令/日志及终态保留，不计Engine通过。包装后checked.CV0gKrxC组件
156项通过且Engine编译通过；两项新候选测试于04:10:43 UTC均失败：options缺少必填
version，另一个全设备metadata计数在观测期间增加6。完整原快照保留，后续阶段未执行。

实际最小options是{"version":1}，使用工厂已验证的规范输入，不绕过parser接受{}。
db.metrics会独立观察各域容量；其他数据库/线程还可能共享真实设备governor，设备总量
不能证明一个请求的零I/O。夹具改用既有实际DeviceIoScopedOperation：只把候选调用
包在run内，seal后断言该同账户请求metadata/data为零；指标读取在scope外，不修改
生产准入或用独立假governor。Observer自身内存从原同一父池计费，压力在它创建后
占满剩余预算，释放observer与压力后恢复原baseline。预算仍由原调用方逐阶段共享。
零I/O断言不删除、不放宽为允许少量metadata，三类生命周期真实成功场景不改为mock。

checked.7k68CZL4在实际源码未变的组件阶段05:12:36 UTC退出101：Catalog37通过，
分页91通过/14失败，多为原30秒deadline/IO_OPERATION_DEADLINE，两个tamper切点未到达。
Engine和后续阶段未执行。实际分页测试程序SHA66aae87a…4922f933与C4bK7SPf/CV0gKrxC
两轮105通过时完全相同，原产物/源码摘要复核通过；不能把失败直接归因新角色算法。
该轮与主线编译重叠；下一轮先完成Engine编译和新角色专项，再在其他构建链结束后
运行原完整组件，仍使用原deadline及默认测试并发，不改生产cap或删除失败/切点。
隔离功能复核不能替代真实并发性能、尾延迟或完整生产认证。

## 6. 真实构建夹具的冻结布局

checked.MYxH3Hbt于05:18:44 UTC退出101，新候选专项1通过/1失败；坏角色及调用方
预算的请求级零I/O证据通过，真实Ready场景在prepare_build的静态布局准入处拒绝，
错误为PAGED_RETENTION_BUILD_FACTORY_CONTRACT，尚未执行发布或角色打开。
原源码、实际Engine产物和完整失败日志保留，后续组件/严格/交叉未执行。

最小options虽合法，其默认每表data/tree上限为4/1 GiB，四表总上限至少20 GiB，
不能与夹具4 GiB workspace限额搭配。下一步使用父模块既有table_config的有界
data/tree/locator布局，通过公开PagedRetentionOptions字段编码规范options；generation/
base仍由真实registry绑定，不手工修改provider_config或绕过静态plan验证。
文件、工作区、父内存、请求I/O及原30秒期限不增大；成功仍必须真实构建、最终
FullArtifact重开和实际Catalog生命周期转换。该修正不是生产默认布局或性能优化。

checked.bUxTQ3mP按本设计修正后于05:36:45 UTC COMPLETE / TERMINAL退出0；
156项组件与74项不重复Engine/API专项全部通过，严格Clippy、原ARM64交叉及静态/
工具门禁通过。受测8a42a62b加完整工作区patch/新文件归档，原样提交1b87e2dc，
详见[候选打开验证](../RETENTION_CANDIDATE_OPEN_VERIFICATION.md)。前四轮失败保留，
本次功能成功不证明性能归因、完整软件组合或公开生命周期已完成。
