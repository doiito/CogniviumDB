# 严格配对稀疏重建：准入与资源观察验证

日期：2026-10-07。状态：Partial；独立分支，未合入主线。
先行设计9bf72eb2，首轮实现6e5e9fe6；c57adba0细化执行器后，以9f1591b3实现单臂、收据及系列控制。
真实模型入口与完整provenance绑定仍未接通，不是完整真实配对验收或正式性能报告。

## 实现

- 共通纯Rust配对计划：Pilot限1至4对、Formal限30至128对，显式解析、AB/BA交替；
  有界账本拒绝乱序/漏臂/重复/身份漂移，失败样本不能被另一臂成功覆盖。
- 稀疏配置准入：冻结两份完整规范配置，除document_reuse外逐字段相等；
  bundle/native路径、线程、Provider与预算的额外差异拒绝，保留不同的完整摘要。
  原60秒和4 GiB父策略不变；在更大父池下已获准的文档仍须重新按4 GiB准入。
- 共通设备只读观察器：只持有全局计数状态，不保留操作观察器、I/O permit或容量预留。
  直接克隆治理器可能延长操作观察器内存预留，现通过独立SnapshotObserver隔离该所有权。
- hdd-benchmark显式特性下的Database只读资源观察：不持有Database/model/cache，
  拒绝本身或祖先为prepaid的内存句柄；关闭后仍可观察同一账本，不能申请/清空/退款。
  默认服务不编译这个Database观察入口；正常资源准入/热路径和format未改变。

新模块分别为269行配对计划、156行配置准入、132行Database观察和75行设备观察；
engine.rs只增加模块/导出接线，当前1458行。均满足3000行硬门禁。

## 已取得证据与介质边界

本地原始记录在分支target/verification/adr-0384/，source.txt及source-files.sha256
绑定6e5e9fe6和对应文件。共享硬盘空间不足期间，按作用域分别验证：

1. 纯计划独立Rust测试3项通过，覆盖所有30至128对的Formal数量、顺序、边界和错误收据；
   这些循环是协议单元测试，不是执行了真实模型性能样本。
2. 资源治理小crate在持久卷测试根下46项通过、3项显式忽略；包含2项新增观察器所有权测试。
   该crate严格Clippy通过。使用原Rust1.98.1/GCC14.2.0、单任务、关闭增量缓存，
   仅这一不链接数据库/模型的小作用域显式使用1 GiB余量；大型组合8 GiB门槛没有下调。
3. 提交后的同crate复核遇到仅566,333,440 B可用，保护器退出75、pid=null，未启动测试；
   resource-governor-committed.log保留拒绝，不能把它写成复核通过。
4. 随后共享硬盘报告可用空间为0。创建独立/tmp/cognivium-build-0384.CtTkYB，
   仅放编译产物和功能测试临时数据，继续使用8 GiB保护器、固定工具链和CARGO_INCREMENTAL=0。
   没有移动源码/参考项目，没有清理共享缓存，没有执行真实模型/HDD性能测试。

tmpfs功能链绑定同一6e5e9fe6，dirty仅原有:memory:.ses：

| 检查 | 终态 | 不代表 |
|---|---|---|
| Database资源生命周期 | 3项通过：正常关闭、unwind、prepaid祖先拒绝 | 尚未证明真实模型每臂关闭后归零或RSS回收 |
| 稀疏配置准入 | 3项通过：相同路径/不同摘要、额外差异拒绝、较大父池不能放宽配对 | 尚未执行模型重建或正式配对 |
| 集成到soak目标的共通配对计划 | 3项通过，是前述纯计划的再次执行 | 不是新增三组性能实验 |
| root库/soak静态检查 | 严格Clippy通过，原链16:51:29 UTC退出0 | 不是完整workspace测试 |
| root全目标/全特性、全workspace全目标/全特性 | 严格Clippy均通过，workspace阶段45.79秒退出0 | 不是production构建或服务E2E |
| 固定GCC14.2.0 ARM64全workspace/全目标/全特性 | 交叉check通过，1分40秒 | 不是原生ARM64执行或双向互换 |

格式、架构/工具链和正式文档门禁通过。
功能链原始source/dirty/boundary/stages、各测试、全工作区Clippy和ARM64交叉日志，
已将约108 KiB小型证据归档至target/verification/adr-0384/tmpfs-functional/，不依赖/tmp长期保留。
tmpfs成绩只支持编译与功能合同，不能替代持久介质故障、HDD吞吐/尾延迟或生产认证。
原主线75d95455及旧分支的完整软件成绩不移记为6e5e9fe6通过。

## 单臂执行、持久收据与系列控制（9f1591b3）

case/record/journal/series分别负责真实恢复及build API、共通结果断言、有界发布与目录所有权。
单臂保持源head1495/gen2、结果256条/gen3/commit1496和60秒/4 GiB；只计原build调用返回耗时。
普通错误或panic后先销毁Database再观察原账本，缺失观察不当成零；诊断错误不覆盖原构建失败，
panic没有完整build返回则不伪造时长。收据只含阶段、稳定错误码、摘要和计数，不复制业务文本。

JSONL以create-new/0600创建并sync父目录，单帧128 KiB/系列16 MiB；每帧write/flush/sync成功
才推进配对账本。错序、重复、缺臂、配置或系列身份漂移、非零/未知关闭资源均不能all-pass。
系列控制以AB/BA执行；普通单臂失败仍运行另一臂，基础设施错误则停止，不生成成功summary。
成功pair仅回收自己的新建临时目录；失败pair和模型共享父目录一起保留，避免父fixture析构误删。

绑定9f1591b3的/tmp/cognivium-build-0384.CtTkYB/executor-logs记录：

- 新增16项功能/故障测试与原配置3项通过；共通纯计划3项另行通过。
- 覆盖write/flush/sync失败不推进、frame/series上界、真实备份恢复后Manifest漂移拒绝、
  Database关闭/错误/unwind与锁释放、五类资源非零反例、普通失败继续第二臂、父子目录保留及成功回收。
- 全workspace/all-target/all-feature严格Clippy及固定GCC14.2.0 ARM64交叉检查通过；
  格式、3000行/依赖架构、工具链及正式文档门禁通过。所有新模块少于400行。
- 成功系列用显式合成计数验证控制协议，没有真实模型推理，也不证明HDD durability或性能。
- 完整soak首次从仓库工作目录运行：71通过/17失败/5忽略，退出101。17项旧夹具使用
  tempdir_in(current_dir)，因此TMPDIR不能转移其数据；实际被持久卷available=0的DEVICE_CAPACITY拒绝。
  原日志soak-all.log保留，不能记作完整通过，也没有降低数据库1 GiB应急预留。
- 后续从成功Cargo调用绑定的实际dev测试产物、切换至tmpfs功能工作目录复核：88通过/5忽略，
  43.07秒、退出0。实际产物SHA256为ef6a5269256882c95f50229fc5d66087db874dc0d9dd6a287ae989ed48cf4c55，
  没有复制或猜测可执行文件路径。不改写持久卷失败，不把功能结果算作硬盘验收；
  8 GiB外层保护覆盖实际工作/构建目录。source/dirty/文件摘要、命令脚本及所有终态小日志
  归档于分支target/verification/adr-0384/tmpfs-executor-9f1591b3/，不依赖/tmp长期保留。

目前journal头只绑定计划/配置/series摘要；完整源码、实际可执行文件SHA256、优化profile、
模型/native和源Manifest身份绑定尚未接通，因此没有暴露可绕过准入的真实模型入口。
原两个固定备份用例和其历史失败不改写，完整产品execution_ready仍为false。

## 必须继续的工作

- 有界冻结源Manifest、完整模型/源码/实际产物身份绑定、持久根/容量准入和真实系列入口仍未接通。
- 使用共享已校验bundle、独立Database/session/cache的真实pilot，再执行至少30对AB/BA；
  原256条/60秒/4 GiB、完整结果断言与每臂关闭后资源归零均必须验证。
- 明确enabled全冷场景，不能用恢复填充后的缓存结果冒充；旧debug61.429秒失败不改写。
- 当前9f1591b3完整workspace测试、production全目标/特性、SDK/ABI/HTTP和三组E2E仍未完成。
- 共享盘容量需授权释放或扩容；约32 GiB增量缓存尚未删除。原生双架构/互换、物理HDD、
  领域质量、RSS/P99、故障/长稳和安全门禁继续开放。

新基础模块通过不关闭整个配对实验，更不关闭全产品验收；execution_ready=false。
