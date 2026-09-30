# 长稳认证控制面验证记录

## 结论

ADR-0341第2步实现了独立`soak-certification`控制面基础；后续ADR-0342/0343增量增加了工作负载/进程收据合同、
失败attempt链、单attempt runner、只读inspect和独立有界Process executor；ADR-0344进一步接通根命令和真实Database
Core Durable worker，ADR-0345/0346交付不可变最终报告与可合并逐操作延迟证据，ADR-0347交付非权威双槽checkpoint、
有界尾部重放和周期完整复核，ADR-0348关闭10个状态清理/发布边界的Error、panic和独立进程exit矩阵，ADR-0349又关闭
业务完成与下层持久边界的Error、panic、独立exit、SIGTERM和SIGKILL矩阵。它能持久保存冻结计划、工作负载和不可变窗口事件，在普通重开时恢复已验证前缀、在门槛到期及
认证读取时顺序重算原始authority，并严格区分`smoke`、24小时、7天和30天等级。它不是一次长稳运行证书，
也没有把尚不存在的上一正式版本兼容标记为通过；项目整体“长稳和升级”状态由`Planned`提升为`Partial`。

## 已实现合同

- `plan`固定run ID、源码revision及dirty状态、架构、seed、窗口/间隙/事件/重试/控制字节上限、预期格式集合摘要、
  工作负载摘要、Database配置摘要、认证等级和十二类覆盖最小值。非smoke计划拒绝dirty revision、空覆盖或不足以达到
  等级时长的窗口计划。
- `WORKLOAD.bin`以固定512字节小端wire冻结完整provider key、六类每窗口操作、八类周期、tenant/维度、结果/文本/扫描/
  join/窗口操作/deadline/备份保留及允许降级上限；plan摘要绑定、最大可达覆盖、周期关系、单窗口目标和总认证时长可达性
  在创建控制根前验证。
- 对象安全`WorkloadProvider`和最多256项的不可替换完整key注册表允许增加领域profile而不修改控制store。未知或重复provider、
  provider私有配置超限及无法满足plan覆盖的配置均失败关闭。
- `WindowRequest`和`WindowReceipt`分别为固定512/13,312字节wire；请求绑定run/plan/workload/config、sequence/attempt、前一事件、
  期望Database head/identity、确定seed和绝对deadline；收据绑定请求、head、精确操作计数、资源、单调有效时间、四类语义摘要及
  query/write/maintenance三类固定直方图。
  两者共享有界固定wire完整性内核并具有独立domain。
- `AttemptDiagnostic`为固定512字节wire，只保存稳定错误码、失败阶段、exit/signal/timeout事实、时间及有界stderr摘要，
  不保存message、secret或业务正文。全局前一诊断摘要防止删除/插入，文件名再绑定sequence与attempt。
- plan为512字节、当前唯一event v1.2为13,312字节固定小端wire；magic、major/minor、精确长度、reserved全零、payload CRC、
  payload BLAKE3、规范全文件BLAKE3和header CRC逐层失败关闭。golden绑定完整文件字节而非宿主内存布局。
- event绑定run/plan、连续序号、前一event摘要、attempt、数据库head前后值、单调有效时间、墙钟、十二类操作计数、
  十二类资源观察、覆盖位图、精确请求、oracle/metrics/database identity、结果分布摘要及实际降级位。早期开发期event v1.0
  直接拒绝，不增加兼容reader；该控制格式与分页向量format 1.3相互独立。
- store只接受固定私有namespace和普通文件/目录；未知成员、符号链接、gap、fork、损坏、尾随、计划/owner漂移均零删除失败关闭。
  每个事件先create-new写入同目录pending、文件sync、完整回读，再用hard link no-replace发布并同步目录。
- 内核文件锁限制单写者。重开只协调一个可证明的尾部pending：未安装的完整下一事件完成发布；已安装且逐字节相同的
  尾部pending仅清理临时名；其他情况保留证据并拒绝打开。
- 同一最新事件可逐字节幂等重试，历史重写或同序号不同内容拒绝。发布进入不确定区后句柄会poison并要求重开协调。
- 权威重开和聚合按固定序号顺序读取，常驻状态与事件数无关；计数与时间全部checked累加。smoke无论运行多久都只能得到
  `SmokeOnly`，生产等级只有事件数、有效时长、覆盖和最大间隙同时满足才得到`Eligible`。
- Store以create-new+sync持久发布`WORKLOAD.bin`，每次重开重新验证其完整wire及与plan的摘要关系；磁盘篡改零删除失败关闭。
- 失败attempt使用与event相同的create-new、完整回读、hard-link no-replace和目录sync合同。每序列只接受连续attempt；成功event
  的attempt必须精确等于已验证失败诊断数加一。重开联合顺序扫描event与diagnostic，尾部pending只恢复到完整旧或完整新事实，
  总诊断字节和单序列attempt均由plan前置约束。
- Store本身重新验证每窗口精确操作计数/时长、Database identity连续性及由相邻墙钟推导的精确gap，不能由runner调用方伪造。
- 对象安全`WindowExecutor`只返回有界typed成功/失败事实；`SoakRunner`每次只推进一个attempt，在启动executor前检查event、attempt
  和diagnostic容量，二次验证收据及其进程时间包络，成功发布event，失败或坏收据发布diagnostic，不隐藏自动重试循环。
- `SoakStore::inspect`使用共享非阻塞锁重验plan/workload/owner及全部authority，并验证唯一尾部pending但绝不发布或清理；
  写监督器活跃时返回冲突，pending不计入已提交聚合。
- runner允许executor返回重启前已经耐久发布的同业务身份请求，但只接受不晚于提议时间的原请求；plan按成功event与最大失败
  diagnostic共同计算请求记录/字节，并将event、request和diagnostic的共同最坏情况计入控制容量。
- 独立`cognivium-soak-process`创建严格`state/requests`命名空间，以0600固定请求、create-new、文件sync、精确回读、hard-link
  no-replace和双目录sync发布；已发布同身份请求在监督器重启后复用原字节，不完整未发布pending可安全重建，损坏final、未知成员、
  符号链接和容量少一失败关闭。
- Process executor直接执行规范绝对程序，不经过shell，清空环境后只继承显式allowlist，stdin固定null。stdout/stderr设为非阻塞并由
  单一循环以固定buffer交替排空；stdout只保留13,312字节和尾随状态，stderr只摘要有界前缀。worker位于独立进程组，deadline/
  输出越界按TERM→grace→KILL推进，后代持管道也受drain grace约束，所有路径wait回收。
- 两个crate均禁止`unsafe`且不依赖Engine、HTTP、索引或存储实现；所有生产源码文件均满足3000行硬上限。
- worker可在监督器持有写锁时无锁双读不可变plan/workload/owner，并只接受精确位于控制根`state/requests`内的规范最终请求；
  路径逃逸、symlink、权限/长度或业务身份不符均在Database打开前失败关闭。
- 根`cognivium-soak init/run/inspect/worker/report`已接通真实Database窗口。当前`core-durable@1.0`只允许Smoke，覆盖稳定幂等ingest、
  current/historical/Strict retrieval、checkpoint、Full verify、backup和恢复库独占/只读重开；监督器不打开Database，worker不写控制authority。
- PLAN唯一v1.1冻结authority尾部重放记录数、完整复核记录数与有效时间上限。`state/authority`以两个固定1,024字节slot保存
  可丢弃派生进度；run/plan/workload、相邻generation、前驱摘要、目录stamp、终端锚点和规范下一成员均验证后才能走快路。
- event/diagnostic提交后才发布状态；缺槽、坏槽、落后、错误奇偶/代际/前驱均回退有界后缀或完整authority。普通
  `aggregate()`为O(1)目录检查和内存快照，`inspect`、最终`report`及到期复核仍完整扫描，不能从状态签发证书。
- 状态发布的3个损坏集合清理点和7个后继发布点均有Error、panic及独立进程`Exit(86)`恢复。后继case从真实双槽覆盖旧目标，
  每个case均复核authority、完整`inspect`、同根继续提交和再次重开；默认feature不链接测试controller。
- 真实worker的5个业务完成case、93个下层首occurrence和34个可重复中间/末次case分别覆盖五种故障动作，共660个
  进程恢复场景；每次均证明失败diagnostic、唯一恢复event、精确head/操作计数、backup/restore摘要和无staging残留。
  完整覆盖见[业务持久边界验证](SOAK_BUSINESS_BOUNDARY_VERIFICATION.md)。

## 自动验证

在x86-64开发主机执行：

```text
cargo test -p cognivium-soak-certification
61 passed; 0 failed; 2 ignored performance profiles

cargo test -p cognivium-soak-process
14 passed; 0 failed

cargo test --bin cognivium-soak
12 passed; 0 failed; 1 ignored performance profile

cargo test --test soak_product_process -- --nocapture
2 passed; 0 failed

cargo test --locked --test soak_business_fault_process --features fault-injection -- --test-threads=1
13 passed; 0 failed; 660 formal process recovery cases

cargo clippy -p cognivium-soak-certification --all-targets --all-features -- -D warnings
passed

cargo clippy -p cognivium-soak-process --all-targets --all-features -- -D warnings
passed

cargo clippy --workspace --all-targets --all-features -- -D warnings
passed

cargo build --locked --workspace --all-targets --all-features --profile production
passed

cargo test --workspace --all-targets --all-features
passed; no failures (opt-in physical-media/native-interchange tests remain ignored by their explicit gates)

./scripts/check-architecture.sh
ARCHITECTURE PASS

./scripts/check-formal-docs.sh
FORMAL REFERENCE PASS

./scripts/check-arm64-cross.sh
passed; full workspace/all targets/all features
```

ARM64命令使用固定GCC 14.2.0 AArch64 C工具链且没有关闭NEON编译路径，但仍只证明源码和依赖图可为该target编译，
不能替代原生ARM64上的NEON执行、golden执行、进程恢复或性能认证。固定wire golden现覆盖plan、event、workload、request、
receipt和diagnostic完整字节；专项负例覆盖损坏、未知版本、截断、尾随、reserved、plan/workload错配、不可达时长、
请求/收据/进程时间包络漂移、操作数/identity/gap伪造、锁竞争、幂等重试、只读pending检查、尾部pending两种崩溃事实、
未知成员及符号链接。根进程E2E另在workspace持久ext4上覆盖三次独立worker重启、backup/restore，以及完整业务提交后丢失
收据、下一attempt按相同业务身份重放并收敛；直方图负例和随机排序oracle见ADR-0346专项验证。ADR-0347另以128个event、
30对production样本验证快速重开与O(1)聚合，P50相对完整路径约54.2×和2,492×，详见
[双槽加速验证](SOAK_AUTHORITY_ACCELERATOR_VERIFICATION.md)。ADR-0348的10×Error、10×panic和10×独立进程exit矩阵也已通过；
ADR-0349的660-case业务/下层Error、panic、独立exit、SIGTERM、SIGKILL矩阵也已通过。它们证明用户态进程终止恢复，
不冒充硬件断电。设备型号为Virtual Disk且物理读取为0，因此不构成物理HDD证据。

## 尚未完成，不能据此宣称

- 完整production profile仍缺Memory、GraphRAG、索引build/activate/catch-up/reclaim、retention、容量拒绝、credential轮换和受控fault；
- 真实near-full/ENOSPC、daemon credential轮换、静态数据密钥/KMS、24小时/7天/30天运行；
- 当前提交原生x86-64和ARM64、物理HDD/NVMe介质与长期资源/SLO认证；
- 首次正式发布后的真实N-1 producer/consumer、前进迁移和回滚门禁。首次正式发布前该项是
  `not_applicable_pre_release`，不是pass，也不要求恢复分页向量format 1.0～1.2 reader/writer。
