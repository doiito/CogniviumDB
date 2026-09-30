# ADR 0347：长稳Authority双槽加速状态与有界全链复核

- 状态：Implemented；软件加速与状态发布故障矩阵已完成，双原生物理介质认证仍开放
- 日期：2026-10-01
- 关联：ADR-0341～0346、ADR-0348

## 背景与问题

当前`SoakStore::open`先枚举全部event/diagnostic，再从序号0读取、校验并聚合每一个固定记录；监督器随后在每次attempt前调用
`aggregate()`，又重复枚举和读取完整历史。30天、5秒窗口约产生518,400个13,312字节event，仅event内容约6.43 GiB。
即使聚合内存是O(1)，重启和逐窗口决策仍会形成O(N)读取，逐窗口重复调用最终接近O(N²)，不适合作为生产长稳控制面。

event与diagnostic文件仍是认证authority。加速状态只能缓存一个已经验证过的前缀及其聚合结果，不能改变以下边界：

- `inspect`和最终`report`必须从原始文件完成全量namespace与内容验证；
- 缓存损坏、缺失、落后或与authority不一致时只能回退原始链，不能据缓存签发证书；
- 已提交文件的长期静默损坏必须由计划内全链复核和最终报告发现，不能把“最近一次状态可解码”解释为历史文件健康；
- worker仍不能写event、diagnostic或加速状态，单写者锁仍是唯一控制面写权限。

## 决策

### 模块与依赖方向

新增模块按一致性职责拆分，避免继续扩大`store.rs`：

```text
authority_progress.rs
  <- aggregate.rs / event.rs / diagnostic.rs
  -> authority_state_wire.rs
  -> authority_state_store.rs
  -> authority_replay.rs
  -> store.rs
```

- `authority_progress`：拥有可恢复运行游标、简单聚合快照、event/diagnostic的单步checked转换及状态语义验证；
- `authority_state_wire`：只拥有固定小端格式、CRC-32、BLAKE3、全零reserved和跨架构golden；
- `authority_state_store`：只拥有`state/authority`清单、双槽选择、发布、目录同步和状态恢复；
- `authority_replay`：选择快速重开、尾部顺序重放或完整authority扫描，并返回typed恢复来源/计量；
- `store`：只编排锁、pending协调、authority发布和上述组件，不再实现第二份聚合算法。

所有生产Rust文件继续低于3,000行；核心保持safe Rust，不引入mmap、Direct I/O、异步runtime或架构专用代码。

### PLAN v1.1与有界策略

项目尚未发布，PLAN开发期格式从唯一v1.0升级为唯一v1.1，不保留双reader。512字节总长不变，使用原reserved区域新增
`AuthorityStatePolicy`：

- `max_tail_records`：选择到的状态最多允许顺序重放多少个event+diagnostic；超过时直接执行全链扫描；
- `full_rescan_records`：自上次全链复核后最多允许提交多少个authority记录；
- `full_rescan_active_ns`：自上次全链复核后最多允许累计多少有效窗口时间。

三个值必须非零并受PLAN中event/attempt总上限约束，所有差值使用checked arithmetic。记录数门槛限制失败attempt风暴，active门槛限制
成功窗口长期运行；任一先到即在下一次监督决策前执行全链复核。策略进入PLAN摘要，因此重启、worker请求、event和最终报告都绑定同一
检测时限，运行时参数不能放宽。

生产CLI显式提供这三个计划参数并给出保守默认值：尾部重放最多4,096条、全链复核最多32,768条或24小时有效运行时间。
Smoke/E2E可以显式使用更小阈值验证转换，但不能在run阶段修改已冻结计划。

### 1,024字节状态格式

`state/authority/slot-0.bin`与`slot-1.bin`是唯一合法成员，每个固定1,024字节。header至少绑定：

- magic、major/minor、header/total length、generation及前一状态完整文件摘要；
- run ID、PLAN摘要、WORKLOAD摘要；
- payload CRC-32/BLAKE3、domain-separated完整文件BLAKE3及header CRC；
- 全零reserved。

payload保存：

- event/diagnostic计数、当前sequence的失败attempt数及两个终端摘要；
- 最后Database head、identity、完成墙钟；
- `SoakAggregate`可推导所需的active、maximum gap、十二类计数、coverage、四个资源峰值；
- 最近一次全链复核的event/diagnostic计数、active值及终端摘要；
- event与diagnostic目录的本地namespace stamp，用于识别状态发布后是否发生目录成员变化。

`CertificationDecision`不持久化，读取后由PLAN和计数重新推导。空链的所有optional值必须使用唯一零表示；非空链必须完整。状态不保存
报告所需的延迟直方图、失败stage分布、I/O累计或结果摘要链，因为最终报告必须扫描authority，不允许从加速快照生成认证证据。

状态generation独立于event/diagnostic计数：每次状态发布加一，周期性全链复核即使authority未增加也能形成新generation。slot由
`generation % 2`选择。两个合法槽同时存在时必须generation相邻，且新槽的`previous_state_digest`必须等于旧槽完整摘要；否则状态
集合不可作为快路输入。

### 快速重开、尾部重放与回退

加速状态是可丢弃派生数据，打开顺序固定为：

1. 获取现有独占`LOCK`并验证根、PLAN、WORKLOAD、OWNER及未封存状态；
2. 严格清单并解码两个slot，选择最高合法相邻generation；
3. 将状态的run/plan/workload、计数、终端摘要、聚合和全链复核水位做完整语义复核；
4. namespace stamp未变化时，直接读取并验证终端event/diagnostic锚点，同时探测规范下一成员与pending边界；
5. stamp变化或发现规范后缀时，枚举名称并从状态计数开始顺序读取后缀；每一步复用与全量扫描相同的
   `AuthorityProgress::apply_*`，不得复制较弱验证器；
6. 后缀超过`max_tail_records`、无合法槽、状态语义/锚点不一致，或全链复核门槛到期时，从序号0扫描原始authority并重建状态；
7. unknown成员、symlink、gap、fork、非尾部pending或原始链损坏始终失败关闭；只有缺失、截断或损坏的已知状态slot可以在成功全链扫描后重建。

namespace stamp只用于避免无变化目录的全量枚举，不是完整性证明。它不能发现旧文件的原地内容修改；终端锚点、计划内全链复核和最终
报告分别提供即时尾部绑定、有限检测周期和最终认证。具有控制根任意写权限的攻击者不在无密钥本地摘要的防篡改边界内；外部签名仍是
独立发布门禁。

### 运行期O(1)聚合

`SoakStore`持有`AuthorityProgress`而非零散计数。event或diagnostic成功安装并同步后，以同一个typed转换更新内存；`aggregate()`只
克隆已验证快照，不再枚举目录或读取历史。监督器每次attempt前调用可变的`refresh_if_due()`：未到复核门槛为O(1)，到期则全链扫描、
逐字段比较当前快照并发布刷新状态。这样长期单进程运行也受PLAN检测时限约束，而不是只有重启才触发复核。

`inspect`继续获取共享锁并全量扫描；`report`继续获取独占锁并以一次完整authority扫描生成报告。它们可以读取状态用于展示加速健康度，
但不得用状态跳过任何认证读取。

### 发布与崩溃恢复

每个authority记录的持久顺序固定为：

1. 写pending、文件sync、完整回读；
2. hard-link no-replace安装final并sync authority目录；
3. 更新内存`AuthorityProgress`；
4. 删除pending并再次sync authority目录；
5. 捕获稳定namespace stamp；
6. 删除目标旧槽并sync `state/authority`，create-new写新槽、文件sync、完整回读，再sync目录。

任何final安装后的错误都把当前store置为poisoned并要求重开；已经提交的authority绝不回滚。崩溃可能留下旧状态、单槽或已提交final加
pending，但重开总能从旧合法槽重放后缀，或从原始链重建。状态绝不先于final目录sync，因此不能指向尚未耐久的authority成员。

初始化创建0700的`state/authority`并发布generation 0的空链slot。父`state/`还允许独立的`requests/`目录；两个子namespace互不枚举、
互不删除。状态发布的固定2 KiB容量进入PLAN控制空间准入。

## 为什么不使用Merkle Tree

Merkle Tree适合随机范围证明和两份已知树之间的差异定位，本问题却是单写者追加日志的尾部恢复：event/diagnostic摘要链已经以O(1)状态
提交下一个成员。若不读取历史leaf，Merkle root同样不能证明某个旧event文件今天仍未损坏；若读取全部leaf，则没有消除全量扫描。
为每个13 KiB记录另建树还会增加随机写、恢复协议和HDD寻道。

因此本设计复用线性摘要链和双槽checkpoint。将来只有出现“远程范围证明/稀疏差异修复”的真实需求且在物理HDD上证明收益后，才独立
引入分块Merkle sidecar；它仍不能替代最终authority扫描。

## 实现与验证结果（2026-10-01）

- PLAN已升级为唯一v1.1并冻结三个策略字段；开发期v1.0直接拒绝，不维护双reader。
- `AuthorityProgress`、状态wire、双槽store、快速重开、尾部重放与完整回退已按上述依赖方向拆分实现。普通运行期
  `aggregate()`只读取两个目录stamp并克隆内存快照；`inspect`、最终`report`和到期复核仍扫描完整authority。
- 状态目录严格限制为0700，slot限制为0600、固定1,024字节；unknown、symlink、错误权限、缺槽、双损坏槽、错误槽位奇偶、
  非相邻generation、错误前驱摘要与generation溢出均有失败关闭或回退测试。监督器输出低基数`authority_recovery`字段。
- x86-64全workspace strict Clippy、全目标/全feature测试、production构建、正式文档和架构门禁通过；固定GCC 14.2.0的
  ARM64全workspace交叉检查通过。控制crate为61项普通测试、2项显式持久盘性能测试。
- ADR-0348已把3个损坏双槽清理动作和7个后继状态发布动作逐点接入仅测试/显式feature可用的controller；10个Error、
  10个panic及10个独立进程`Exit(86)` case全部证明已提交authority不丢失、恢复与完整`inspect`一致且同一根可继续写入。
  后继case先形成generation 0/1双槽并真实删除已有目标槽；默认生产依赖图不链接测试controller。
- [持久ext4原始报告](../performance-reports/2026-10-01-soak-authority-accelerator-x86-64-persistent-ext4.json)绑定实现提交
  `dfc56c4`，使用128个event和30对交替样本。快速重开P50/P95为65.2/112.0 µs，完整inspect为
  3.534/6.042 ms；运行期aggregate为1.4/1.8 µs，完整扫描oracle为3.489/3.536 ms。对应P50约54.2×与
  2,492×，中位read syscall分别从266降到16、从260降到4，所有聚合逐次相同。
- 性能主机为共享`ROTA=1 Virtual Disk`，报告物理读取均为0。该结果关闭持久文件/热缓存的软件因果门禁，不关闭物理HDD
  cold/warm、独占主机、原生x86-64/ARM64或长期SLO门禁。状态发布软件故障矩阵已经关闭，但独立进程exit不冒充硬件掉电。

## 实施顺序

1. 升级PLAN唯一格式并交付策略边界、golden和旧minor拒绝；
2. 实现`AuthorityProgress`，让全量扫描、append和尾部重放共享单步转换；
3. 实现状态wire、双槽选择/发布、0700 namespace和损坏矩阵；
4. 接入初始化、打开、pending协调、append/diagnostic及运行期O(1)聚合；
5. 保持`inspect/report`全量扫描，增加状态健康/恢复来源的低基数可观测结果；
6. 覆盖每个删除/sync/create/write/readback/sync边界的Error、panic和独立进程退出恢复；
7. 在workspace持久ext4执行30对全扫/加速重开及逐窗口aggregate消融，保存CPU、wall、读字节/调用和输出摘要；
8. 运行全workspace测试、strict Clippy、production build、正式文档、文件行数和固定GCC 14.2.0 ARM64交叉门禁。

## 验收门禁

- PLAN/state跨x86-64与ARM64逐字节一致，unknown version、reserved、CRC/BLAKE3、长度和语义损坏全部失败；
- 空链、单槽、相邻双槽、缺槽、截断槽、落后一/多代、generation溢出、错误前驱摘要及状态与终端authority错配均有测试；
- event/diagnostic交错后缀、pending安装前后、尾部重放阈值少一/等于/多一及两个全链复核阈值均走唯一状态转换；
- unknown、symlink、gap、fork、旧文件损坏在对应全链门禁失败，缓存不能令最终report成功；
- 状态发布所有持久边界退出后，重开只得到完整旧状态或由authority推导的完整新状态，且不会删除authority或请求文件；
- 长期开启的监督器每次普通决策不产生历史内容读取；到期复核与最终报告输出逐字段等于独立全量oracle；
- 持久ext4配对报告证明加速重开及O(1)聚合收益且无额外authority字节变化；Virtual Disk结果不能关闭物理HDD门禁；
- 全源码低于3,000行，全量门禁及ARM64交叉检查通过。

## 不采用

- 不把双槽状态设为认证authority，也不从中生成final report；
- 不只保存event count而遗漏diagnostic失败前缀、Database identity、时间链或聚合溢出状态；
- 不在状态文件上原地truncate/覆盖；掉电时必须始终保留另一完整槽；
- 不为未发布PLAN v1.0保留迁移器或双格式reader；
- 不用`/tmp`、tmpfs或warm page cache的单次结果决定HDD默认策略；
- 不以Merkle root、目录时间戳或BLAKE3缓存冒充未读取历史文件的健康证明。
