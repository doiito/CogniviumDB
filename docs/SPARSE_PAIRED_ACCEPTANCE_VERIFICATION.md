# 严格配对稀疏重建：准入与资源观察验证

日期：2026-10-07。状态：Partial；独立分支，未合入主线。
先行设计9bf72eb2，首轮实现6e5e9fe6；c57adba0细化执行器后，以9f1591b3实现单臂、收据及系列控制。
后续按b4e7a938/8a805937设计，以85a65442/0e325e36接通受控真实入口及provenance。
入口和功能合同已实现；dc9854b1首次真实pilot整组失败，详见文末终态，尚无正式性能报告。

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

9f1591b3时journal头只绑定计划/配置/series摘要；当时完整源码、实际可执行文件SHA256、优化profile、
模型/native和源Manifest身份绑定尚未接通。该缺口在下述后续切片实现，不回写当时的通过范围。
原两个固定备份用例和其历史失败不改写，完整产品execution_ready仍为false。

## 受控真实入口（85a65442 / 0e325e36）

先设计b4e7a938后以85a65442实现；8a805937补充环境覆盖准入设计，再以0e325e36收紧launcher。
Rust模块独立负责根/容量准入、源冻结、构建身份交叉验证及执行接线；本地launcher只编译和监督，
不参与推理。两模式均由成功的production Cargo调用选择实际test产物，不重建或猜测产物路径。

- 编译前后已跟踪源码必须无改动且HEAD/有界status摘要一致；未跟踪文件只记录dirty，不读取内容。
  Cargo实际profile/test/features与运行中可执行文件SHA256、编译冻结的revision/dirty/OPT_LEVEL核对。
  显式native GNU target、固定GCC14.2.0/Rust1.98.1；拒绝环境Rust flags、profile和compiler wrapper覆盖。
- 模型/数据/备份/报告根拒绝tmpfs/ramfs及别名；launcher和Rust两次独立准入，8 GiB安全线不变。
  Rust逐阶段核对device/inode及容量，Close仍观察资源；外层复用阶段内进程组容量保护。
- backup-local新增共通有界Manifest元数据解析，现有完整verifier也复用它；冻结canonical摘要明确
  不等于文件完整性证明。每臂seed仍完整验证、复制和读回，并比较冻结Manifest，没有新增全库扫描。
- 一组共享一次pin校验的私有bundle，每臂独立恢复/session/cache。完整两份配置、模型/native、源、
  编译及根证据在首臂前同步进provenance，其域隔离BLAKE3摘要贯穿收据。准备失败保留已有Fixture。
- create-new的setup/entry/launcher结果与系列报告保留失败；进程退出0但缺失真实入口结果、样本或
  完整summary不能通过。proof是受信本地构建记录，不是签名供应链或恶意本机工具链认证。

提交0e325e36（Rust实现仍85a65442）在/tmp独立构建/功能根复核：

| 范围 | 终态 | 边界 |
|---|---|---|
| backup-local完整组件 | 18通过，性能2项忽略 | 覆盖新元数据及原完整校验/发布故障合同，不是介质耐久认证 |
| 配对相关专项 | 26通过，真实入口1项忽略 | 含7项新增Rust合同，不是模型样本 |
| 工具门禁 | 全部通过：Cargo解析10、真实小Cargo合同1、容量保护15、launcher6 | 小型production编译不代表数据库production构建 |
| 全workspace/all-target/all-feature Clippy | 严格通过 | 静态检查，不是完整workspace测试 |
| 固定GCC ARM64全目标/特性交叉 | 通过 | 不是原生ARM64执行 |
| 格式/架构/工具链/正式文档 | 通过 | 最大新模块461行，保持3000行门禁 |
| 实际dev测试产物、tmpfs功能CWD的完整soak | 95通过、6忽略，35.50秒 | 非性能数据；不覆盖旧持久卷17项容量失败 |
| 实际真实入口准入 | SPARSE_PAIR_CAPACITY，退出2 | 持久卷available=0；无新报告目录、编译、模型或完成样本 |

85a65442初轮与0e325e36复核日志分开归档至分支target/verification/adr-0384/的
tmpfs-entry-85a65442及tmpfs-entry-0e325e36；保留source/dirty/文件摘要、脚本、实际产物SHA256和终态。
后续真实入口尚未越过容量准入，不能声明真实production模型闭环或至少30对已通过。

## 受控入口用法

以下入口目前在feat/soak-graph-maintenance分支，尚未合入主线。用实际现存目录替换示例：

```bash
bash scripts/test-sparse-paired-rebuild.sh pilot 1 \
  --assets /persistent/pinned-model-assets \
  --data /persistent/paired-data \
  --backup /persistent/before-sparse-build-64 \
  --reports /persistent/paired-reports \
  --target /persistent/cargo-target \
  --temporary /persistent/build-temporary
```

所有目录必须已有且规范；源必须是固定head1495/gen2备份。模型/数据/备份/报告必须持久存储，
build及其临时目录允许独立介质，所有根均要求至少8 GiB可用。命令不会下载模型、清理缓存或放宽预算。
正式模式显式使用formal与30至128对，顺序AB/BA；pilot只允许1至4对，不允许自动降低正式数量。
报告是每次新建的私有目录，不覆盖旧结果。禁用/恢复填充复用两臂不等同于全冷缓存或物理HDD冷读。

## 必须继续的工作

- 持久盘释放容量后执行已接通入口，验证实际production模型准备、完整provenance、两臂重建及失败现场。
- 使用共享已校验bundle、独立Database/session/cache的真实pilot，再执行至少30对AB/BA；
  原256条/60秒/4 GiB、完整结果断言与每臂关闭后资源归零均必须验证。
- 明确enabled全冷场景，不能用恢复填充后的缓存结果冒充；旧debug61.429秒失败不改写。
- 当前0e325e36完整workspace测试、production全目标/特性、SDK/ABI/HTTP和三组E2E仍未完成。
- 共享盘容量需授权释放或扩容；约32 GiB增量缓存尚未删除。原生双架构/互换、物理HDD、
  领域质量、RSS/P99、故障/长稳和安全门禁继续开放。

新基础模块通过不关闭整个配对实验，更不关闭全产品验收；execution_ready=false。

## 2026-10-07 后续容量观测

ADR-0385实施期间持久卷从零恢复至约13 GiB可用空间，本轮未删除共享缓存。
恢复后的SDK小规模持久ext4功能验证已通过，见[独立记录](SDK_TYPED_MEMORY_VERIFICATION.md)。
以上SPARSE_PAIR_CAPACITY拒绝及当时阻断原样保留；当前下一步是重新校验持久根、固定模型/备份
和8 GiB容量准入，再执行真实配对入口，而不是继续假定磁盘仍为零。SDK功能结果不代表真实
模型pilot、至少30对或完整组合已经重跑；当时源码的这些门禁仍开放。

## 首次严格真实pilot终态（dc9854b1）

2026-10-06 23:43:39～23:51:53 UTC运行原生x86-64、production优化测试产物；
完整Cargo调用成功后才启动模型。实际可执行文件SHA256：
`cb41573d47cf6d69b7cf103d6aed8f0333bff85f763b52c7e51f37c17e333c6b`。
源码dc9854b1、tracked clean，dirty仅原有未归属文件，不记作干净工作树性能认证。
模型/备份/数据/报告为持久ext4，build/tmp在tmpfs；不是物理HDD或OS冷读认证。
固定同一bundle/native及head1495、256条、60秒/4 GiB，执行一对AB：

| 对照 | build返回耗时 | 源进度/提交 | 终态 |
|---|---:|---|---|
| disabled | 60.173秒 | 240/256；head仍1495 | DEADLINE_EXCEEDED，未发布新代 |
| recovery-populated | 29.333秒 | 256/256；head1496 | gen3及结果verify通过，128次document hit |

关闭臂source累计60.050秒，forward增量59.275秒；不是session排队拒绝或容量保护中止。
两臂关闭后的retained memory、inflight操作/字节、容量reserved与各类queued均为零；
这是逻辑账本，不是RSS回收证明。summary记录expected=2、recorded=2、failed=1、
complete=true、all_passed=false；entry/launcher退出101，production_certified=false。
启用臂成功不覆盖关闭臂失败，不计算成功配对加速比，不执行正式30对来掩盖已知失败。

原始日志：`target/verification/adr-0384/real-paired/attempt.1iAUmL/`；
完整provenance、单臂收据和结果：`reports/sparse-pair-pc12ab9j/`（位于同一real-paired目录）。
失败pair和私有bundle保留于`data/.tmpgP0qJK/`；未删除共享缓存。
容量保护观测最低13,011,419,136 B，高于8 GiB；原available=0拒绝保留为历史。

同源码CI运行37547961230的audit/x86-64/ARM64任务均因账户付款/额度未启动，portable跳过；
记录在attempt目录的ci-run-recheck.json、ci-annotations-recheck.txt，初次网络失败产生的空
ci-run.json/ci-annotations.txt不是有效证据。没有修改账户、消费设置或将其记作代码测试失败。
下一步仍须定位并优化forward成本、保持原门槛重验pilot、再做正式30对及完整新组合；
当时native调用只有返回后的deadline检查，其协作式取消边界已由后续ADR-0386设计实现。

2026-10-07 00:21:14 UTC，771ffb90的production优化严格pilot复核已通过：关闭/恢复填充复用
分别52.475/25.762秒、均256条/gen3/head1496、六阶段完整、关闭后资源账本归零，
summary两臂all_passed=true且production_certified=false。见[原生取消验证](NATIVE_SPARSE_CANCELLATION_VERIFICATION.md)
的产物/日志/介质边界；这不覆盖dc9854b1旧失败，不证明性能改善或完整60秒SLA。
正式30对已于01:35:43 UTC结束，60臂功能成功；独立审计发现两次build wall超过60秒，性能门禁失败。
见[正式采样审计](SPARSE_FORMAL_REPEAT_VERIFICATION.md)。原summary未检查wall上限，不能据其all_passed声称性能通过；
ADR-0388先行设计功能/wall双门禁，旧报告和全部超标样本保留。
