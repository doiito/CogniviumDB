# ADR 0345：不可变长稳最终报告、环境证据与封存协议

- 状态：Accepted；最终报告、环境证据与封存协议已实现，逐操作延迟wire已由ADR-0346交付，完整production profile及真实介质认证仍为Partial
- 日期：2026-09-30
- 关联：ADR-0031、ADR-0341～0344

## 背景

后续格式状态：ADR-0346已用receipt v1.1、event v1.2和report v1.1替代本ADR设计时的开发期格式，并交付三类可合并直方图。
下文关于event v1.1缺失延迟的段落保留为本决策当时的约束，不表示当前实现状态。

ADR-0341～0344已经交付不可变计划、事件/失败attempt摘要链、单写者监督器、有界进程执行器和首个真实Database
worker，但`report/`仍为空，`cognivium-soak`也没有最终报告入口。现有`inspect`在共享锁内扫描后立即释放锁；若调用方在
`inspect`返回后自行写报告，监督器可以在二者之间追加事件，报告就不再对应一个封闭的authority前缀。

最终报告还必须避免三类错误结论：把交叉编译当成原生架构执行、把虚拟/逻辑设备当成物理HDD、把
`/proc/self/io`的进程后端字节当成leaf-device物理字节。当前event v1.1只持久化窗口有效时长及结果分布摘要，没有可合并的
逐操作延迟直方图；报告不得从摘要反推不存在的query/write/maintenance P50/P95/P99。

报告本身是认证制品，不是普通日志。覆盖已有文件、接受unknown JSON字段、依赖非规范map顺序、在写入中断后永久阻塞或生成报告后
继续追加事件，都不符合生产合同。

## 决策

### 模块与依赖方向

通用`soak-certification` crate拥有报告的权威语义，不依赖Database、Engine或Linux环境探测：

- `report_schema`：typed报告body/envelope、字段上限、规范JSON、domain-separated BLAKE3 seal和严格reader；
- `report_aggregate`：在既有连续authority扫描中以常量内存汇总时间、操作、资源、失败和窗口时长分布；
- `report_namespace`：`report/`清单、崩溃恢复、no-replace发布、目录同步及封存检测；
- `report_store`：独占锁内重扫、完成判定、环境证据绑定、发布和幂等重开。

根`cognivium-soak`增加独立模块：

- `environment`：只读取构建、OS/kernel、运行架构、mount和leaf-device证据，产生受限typed输入；
- `report`：验证四个运行根与冻结Database配置，调用通用发布器并输出稳定命令结果；
- `build.rs`：从Cargo实际使用的`RUSTC`采集有界编译器release/host/commit信息；源码revision只接受发布流程显式注入的
  构建证明，不能在报告阶段猜测工作树状态。

入口文件继续只做分派；新增生产Rust文件遵守单文件尽量不超过3000行。报告实现不进入`engine.rs`。

### CLI、锁与完成条件

新增：

```text
cognivium-soak report \
  --control-root <absolute> --database-root <absolute> \
  --backup-root <absolute> --restore-root <absolute>
```

四根必须是现存、规范、无symlink且两两不重叠的目录。命令重新计算`database_config_digest`并与PLAN绑定，但不打开Database、
不执行恢复、不修改event/diagnostic/request或业务目录。

发布器对`LOCK`获取非阻塞独占锁，并在同一锁周期内完成根命名空间校验、plan/workload/owner读取、event/diagnostic清单、完整authority
扫描、完成判定、报告编码和最终发布。活跃监督器存在时返回`SOAK_CONFLICT`；不得等待到一个不可审计的未来视图。

报告只在以下条件全部成立时封存：

1. event和diagnostic均无pending，下一sequence没有未解决失败attempt；
2. `event_count >= min_windows`，最后一个成功窗口包含Full verify，事件/head/identity/time链完整；
3. Smoke的聚合判定精确为`SmokeOnly`；非Smoke必须为`Eligible`；
4. 环境证据与plan architecture、runtime config和构建身份一致；任何缺失证据形成显式blocker，不能被默认值解释为通过；
5. 报告大小、字符串、数组、计数和全部checked算术不超过固定上限。

报告发布后，普通`SoakStore::open`、合法worker身份读取和新的监督attempt全部失败关闭；`inspect`继续可读并返回sealed报告摘要。
这使报告成为控制authority的终端事实。删除报告后继续运行不属于支持的恢复协议；需要更多窗口时必须在封存前运行，或初始化新run。

### 报告namespace与崩溃一致性

`report/`只允许：

```text
FINAL.json
FINAL-<64 lowercase hex>.pending
```

最多各一个，必须是普通文件且不得是symlink，单文件上限128 KiB。pending文件名中的hex是完整规范envelope字节的BLAKE3，因而
发布器在写入前已知道唯一目标名。

首次发布顺序固定为：

1. 在内存中完成受限规范编码和自校验；
2. `create_new`写pending，处理短写，`sync_all`，精确有界回读并再次严格解码；
3. `hard_link(pending, FINAL.json)`实现no-replace安装，同步`report/`；
4. 删除同inode pending，再次同步`report/`。

恢复规则只处理上述规范owned pending。完整pending在重新核对其plan/run/终端event/diagnostic摘要与当前完整authority后完成安装；
`FINAL.json`与pending字节相同则只清理pending；没有final的截断/校验失败owned pending可以删除并同步后重新生成，因为它从未成为
可见最终事实。unknown名称、多个pending、final与pending不一致、final损坏或报告绑定的authority已变化全部零删除失败关闭。

已存在的合法`FINAL.json`是幂等成功：发布器重新扫描authority并验证报告绑定后返回已有字节，不用新的墙钟或环境快照改写它。
报告不包含“生成当前时间”；封存时间取最后成功event的完成时间，保证相同事实产生相同字节。

### 规范JSON与强绑定

`FINAL.json`是带换行的UTF-8规范JSON。实现只序列化typed struct，字段顺序由schema冻结；所有动态集合使用稳定枚举顺序或
`BTreeMap`。reader使用`deny_unknown_fields`，拒绝重复键、非整数数值、非规范hex、尾随数据、缺字段和超限输入，并在解码后重新编码，
要求逐字节相同。

envelope固定包含schema major/minor、body、`body_blake3`和`seal_blake3`。seal输入是domain、schema版本、body长度和规范body字节，
避免跨协议重用。另返回完整文件摘要，供`inspect`、制品归档和外部签名流程引用；本批不把未实现的签名冒充BLAKE3完整性。

body至少绑定：

- run ID、PLAN/WORKLOAD/config/expected-format摘要、源码revision及dirty事实；
- profile和tier、计划/实际窗口数、起止墙钟、有效时长、最大gap、连续head和终端Database identity；
- event/diagnostic数量及两个终端摘要、失败stage计数、timeout/exit/signal/truncated计数和有序错误链摘要；
- 十二类操作累计、coverage位和minimum逐项结果；
- RSS、Database/control/WAL/artifact/debt的首个观测/末值/峰值，以及logical/backend/physical I/O累计；
- backup/restore/final verify事实、所有degradation的并集、原始结果分布摘要链；
- 构建、OS/kernel、compile target、runtime kernel machine、四个root的filesystem/mount/leaf-device证据；
- typed verdict、`certified`、认证scope和固定枚举blockers。

任何路径只以role、规范路径摘要和mount证据出现，不写credential、环境变量值、业务文本、stderr正文或请求body。

### 构建、原生架构和介质证据

Rust版本必须来自构建时Cargo实际调用的`RUSTC --version --verbose`，记录release、host和可用commit；
`Cargo.toml rust-version`另记为最低版本，二者不得混用。构建脚本使用有界输出并严格解析。正式非Smoke构建还必须注入规范源码revision和
clean标记；缺失时报告保留`build_revision_unverified` blocker。

运行时使用safe系统接口取得kernel release和machine；machine必须与编译target及PLAN architecture三者一致，才能记录
`native_execution=true`。`aarch64-unknown-linux-gnu`交叉检查只证明可编译，不能满足此字段。

环境探测从`/proc/self/mountinfo`选择每个root最长组件匹配的mount，记录filesystem、mount source、major:minor和只读/可写事实。
块设备经`/sys/dev/block/<major:minor>`有界解析slaves到leaf，排序去重并记录major:minor、model、rotational和逻辑块大小。
overlay、网络盘、缺失sysfs、环路、过深拓扑或多leaf歧义都保存为typed unavailable/ambiguous状态。

`rotational=1`只证明kernel报告的旋转属性，不自动证明独占物理HDD；`Virtual Disk`等虚拟设备必须保持
`physical_media_verified=false`。物理HDD/NVMe认证需要外部受控机器/设备清单与报告leaf事实对拍，不能由猜测型号字符串升级。
进程`backend_*`与leaf `physical_*`保持不同字段；没有可靠设备计数器时后者为`unavailable`，不能用零表示“测得零”。

### 聚合、分布与判定

完整authority只扫描一次内容流；inventory的metadata检查不另读内容。聚合器保持固定大小状态，不保存所有event或diagnostic。
窗口`active_ns`使用确定性整数分桶直方图计算带算法/分辨率标记的P50/P95/P99、min/max/count/sum；总I/O使用checked累加，空间类资源
保存first/final/peak。失败按固定FailureStage数组累计，任意错误码只进入有序链摘要，避免不受限高基数map。

当前event v1.1没有可合并的逐操作延迟分布。因此首个报告必须输出：

```text
operation_latency.status = unavailable_in_event_1_1
```

并把`operation_latency_missing`列入非Smoke blocker；不得用窗口总时长或`result_distribution_digest`伪造query/write/maintenance
P50/P95/P99。后续production profile在升级唯一开发期event/receipt格式时加入有界、确定、可合并的三类直方图，再关闭该blocker。

`certified=true`要求聚合Eligible、clean且构建revision已验证、原生架构、非易失根、目标介质policy已满足、最终verify、零未解决失败、
零禁止degradation和全部profile证据可用。Smoke永远`certified=false`并带`smoke_tier`；虚拟盘、交叉编译、短运行或缺失物理计数不会升级。
单份报告只认证一个architecture/media组合；x86-64与ARM64报告及介质矩阵由后续发布聚合器同时验证，不能互相替代。

### Merkle与重复全量扫描

event和diagnostic当前是线性强摘要链。最终封存是一次性authority证明，必须读取每个成员；仅增加未锚定Merkle root不能消除首次全量
验证，也不能发现已被同时重写的root和leaf。本文把生成报告与完整验证合并为单次内容扫描，避免同一命令重复全量hash。

双槽state或分块Merkle目录可在后续加速频繁`inspect`/resume，但只能作为PLAN绑定、CRC+BLAKE3校验、代际单调且定期与完整链对拍的
缓存；最终报告仍以原始事件/诊断为authority。不能为了减少HDD读取把未验证缓存升级为认证真相。

## 实施顺序

1. 更新需求追踪表并提交本ADR，冻结namespace、schema、封存和缺失证据语义；
2. 在控制crate实现typed schema、规范JSON、常量内存聚合、报告namespace/锁/发布/恢复和writer fence；
3. 在根二进制实现构建与Linux环境证据、`report`命令、inspect投影及运行手册；
4. 完成schema golden、逐字段/逐bit损坏、unknown/duplicate/trailing/超限、锁竞争、pending/final全部崩溃状态及封存后拒写测试；
5. 在非tmpfs持久盘执行真实多进程`init/run/report/inspect/reopen` E2E，保存Virtual Disk不认证的诚实证据；
6. 再设计并升级含三类可合并延迟直方图的production profile wire，之后接入双原生、物理介质和真实时长认证。

## 验收

- 同一authority和证据生成逐字节相同报告；任一body、seal、终端摘要或环境绑定变化均失败；
- 报告生成与监督器互斥，封存后supervisor和worker在Database I/O前拒绝，inspect仍能验证并读取；
- create/write/sync/link/remove/目录sync各故障和独立进程退出只留下空、可恢复owned pending或唯一合法final；
- unknown成员、symlink、multiple pending、损坏final、不同pending/final均零删除失败关闭；
- 聚合对大event/diagnostic数量保持常量内存，计数/字节/时间溢出失败，无第二次内容hash扫描；
- x86-64与ARM64源码门禁通过；原生machine不匹配、tmpfs、虚拟盘、无leaf和无物理计数均产生明确blocker；
- Smoke真实持久盘E2E生成`FINAL.json`且`certified=false`，随后run/worker拒绝，重复report返回相同digest；
- 所有新增生产源码低于3000行，strict Clippy、全workspace测试、production build、正式文档和ARM64固定工具链门禁通过。

## 实施结果

独立`report_schema`、`report_aggregate`、`report_namespace`和`report_store`模块已按本文依赖方向交付。`FINAL.json`使用typed
canonical JSON、body digest和domain-separated seal；`report/`只接受唯一final与content-addressed pending。发布在与监督器相同的
独占锁内完成完整authority单遍扫描、完成判定、create-new写入、sync、精确回读、hard-link no-replace、目录sync和pending清理。
完整/截断pending、final已安装但pending未清理及幂等重复report均已覆盖；unknown成员、symlink、损坏final、不同内容和活跃writer
失败关闭。final存在或pending未决时，监督器open及worker身份读取在Database I/O前拒绝，`inspect`仍能只读返回unsealed/pending/sealed
typed状态。

根命令已增加`report`，并把mountinfo解析抽成`mounts`共通模块供路径准入和报告复用。构建脚本记录Cargo实际rustc的release/host/commit，
运行时通过safe uname、受限`/etc/os-release`、mountinfo和最多64设备/16层的sysfs遍历记录四根证据。源码revision未由正式构建流程注入、
Virtual Disk和leaf物理计数不可用都会形成稳定blocker；本机结果不会被升级为物理HDD或生产证书。ADR-0346已删除由旧event格式导致的
逐操作延迟blocker。

控制crate现有51项普通测试和1项显式性能测试，覆盖规范/unknown/duplicate/pretty JSON、tamper、完成条件、最终verify、未决attempt、锁竞争、完整/截断
pending恢复、final+pending清理、封存后拒写和symlink。真实workspace ext4多进程E2E已执行`init -> 三个worker窗口 -> report ->
inspect -> 拒绝run -> 重复report`，报告保持`certified=false`且重复摘要相同。具体证据见
[最终报告验证记录](../SOAK_FINAL_REPORT_VERIFICATION.md)。

当前唯一开发期格式为receipt v1.1、event v1.2和report v1.1；query/write/maintenance直方图及authority聚合已由ADR-0346交付。
完整production业务profile、外部物理设备attestation/leaf计数、双原生真实时长与制品签名仍须后续切片关闭。

## 不采用

- 不在`inspect`释放共享锁后由CLI自行拼装报告；
- 不覆盖或rename替换既有`FINAL.json`，不把报告删除当作支持的unseal；
- 不用任意`serde_json::Value`、无界字符串/map或非规范浮点输出作为authority格式；
- 不执行Database恢复或写入来“补做”最终verify，最终verify必须来自最后成功窗口；
- 不把交叉编译、虚拟设备、rotational位、backend I/O或短Smoke解释成生产认证；
- 不用Merkle缓存替代首次完整authority验证或最终封存扫描。
