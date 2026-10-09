# 设备准入超时完整计量验证

- 日期：2026-10-09
- 先行设计：ADR-0427，f2bbc615
- 实现：18a3216e；仅设备超时计量/交付私有共通函数及独立测试
- 状态：177项L1/L2通过、9项ignored；不是完整产品或非功能认证

## 原因与保持的边界

主线ab409263的RecoveryPack正常inventory在1ms配置下失败仍保留。
当前调用链的None走acquire_default，它从调用开始创建绝对准入期限，
并在保留容量前和交付permit前检查。无队列不等于不存在期限；None不在
metadata闭包后检查这个1ms。因此原日志不能证明是目录操作服务时间超时，
也没有线程轨迹证明当时具体抢占位置。不能用一次单项通过关闭原失败。

独立已证明缺陷是指标漏计：准入前过期和已admission但permit交付迟到，
原代码都可能返回IO_ADMISSION_TIMEOUT而没有增加timed_out_total。
修复分离退队与计超时；后者不动queue slot。两条交付路径共用原最后期限
检查/RAII退款/释放唤醒；原default wait、期限、cap、公平性、并发和文件
格式未变。没有改RecoveryPack原1ms用例，也没有增加成功路径时钟检查、
锁或计数器操作；性能收益或无回归仍须独立测量，不由源码推断。

## 实际证据链

所有时间为2026-10-09 UTC，记录编译与执行分开。

| 冻结源码/证据根 | 实际执行与终态 | 裁决 |
|---|---|---|
| 93573ff9 / `adr-0427.timeout-counterexample.VWFuI0OH` | 实际handle33646，01:10:58终态101；test编译2.29秒；1个公共acquire过期反例真实失败 | IO_ADMISSION_TIMEOUT已返回，但超时计数0而非1；不是编译失败 |
| 18a3216e / `adr-0427.timeout-l2.sGc0YBDC` | 实际handle94975，01:16:02终态0；三组件test编译4.35秒；新增8、原governor102、RecoveryPack21、WAL46通过 | 共177项独立覆盖，9项ignored不计覆盖；原namespace1ms用例实际执行通过但未关闭原偶发失败 |

证据根在本分支持久`target/verification/`。两轮分别保留stages.log、完整
stdout/stderr、实际命令、Cargo JSON、test inventory、源码/runner摘要和
实际受测程序副本。终态后输入/程序摘要实际复核通过，再更新本文。
没有改写旧失败，未因观察等待重启runner，未在验收期间编辑冻结文件。

### 实际程序SHA-256

| 程序 | SHA-256 |
|---|---|
| 93573ff9 governor反例 | `b4ff948b06fd3944246f4a33adaca45a9daa76063c112f84768438a240567b29` |
| 18a3216e governor | `8c6204c33a55382e5ab511a0a37461273779ee4a37ad37cfae55302f6226bbc3` |
| 18a3216e RecoveryPack | `3c873593a68f4e3118d058365fc220f6a36f595335844f004570fa95c5de14f5` |
| 18a3216e WAL | `66bf70303d1d0e643b9c23488d5c1af4a8e7051d2a34ec28122532f2804cc60b` |

程序由成功Cargo JSON中唯一lib/test executable及filenames成员关系选择，
副本与实际构建程序SHA一致，实际执行副本而非猜测target/debug路径。

## 覆盖与调度

新增8项位于`io/timeout_tests.rs`：四class的data/metadata准入前过期一次
计量、无queue下溢及后续可用；1ms实际到期协议与空容量拒绝；保留其他
workload已经预留但尚未登记的queue slot；晚交付timeout+cancel但零完成；
原observer退款、最终cap不刷新及最后owner归还父费用；实际登记waiter在
迟到取消后获得释放容量；阻塞的原1ms默认准入一次超时；普通Drop只取消。
1ms协议用公共显式deadline模拟调用内抢占，不冒充真实抢占位置追踪。
晚交付使用真实原子reservation/admission和共通交付函数的确定性边界测试，
不是宣称已经观测到实际线程被抢占。原组件默认并发/公平/故障测试保留。

新增8项先跑L1，随后governor回归仅排除这8项已覆盖子集；原102项仍全部
执行，4项性能ignored。RecoveryPack21项/2 ignored，WAL46项/3 ignored，
没有跳过原namespace、耐久、错误/unwind或旧格式矩阵。执行wall分别为
新增0.00秒（日志精度）、governor2.14秒、RecoveryPack2.08秒、WAL60.61秒。
WAL完整必要合同只执行一次，过60秒诊断消息不是超时失败。

三组件all-target/all-feature严格检查1.42秒、no-default严格0.79秒；
fmt/architecture/formal通过，原GCC/musl ARM64 cross23.58秒通过。
没有全Engine、production、SDK/ABI/MCP、多配置E2E或N重跑。仅本计量功能
闭环，后续稳定关联批次仍须实际L3，不继承旧全量成绩。

## 环境与未关闭项

Rust1.98.1、GCC`/usr/local/gcc-14.2.0`、原musl builder与原cross脚本、
jobs2/incremental0；TMPDIR在持久ext4，8GiB守护未降低，L2最低可用
13,203,271,680 bytes。设备为Virtual Disk，不能作为物理HDD性能证明。
新增测试292行、io.rs757行；Engine未变仍1477行，各文件不超过3000行。
主线用户.gitignore未修改，仍为原SHA
`0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e`。

准入超时漏计关闭。原namespace间歇性成功路径失败和Retired默认并发30秒
失败、完整Retention控制/恢复/历史预算、取消后的持久清理计量、全产品
新组合L3、双原生执行、真实HDD、质量/RSS/P99/安全及长稳认证仍开放。
未合入主线，execution_ready=false；原始生产目标没有缩减。
