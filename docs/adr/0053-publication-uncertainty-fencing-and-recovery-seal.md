# ADR 0053：发布不确定性隔离与恢复持久化屏障

- 状态：Accepted；先设计后实现，本 ADR 不代表全部故障认证已完成
- 日期：2026-09-10
- 关联：ADR-0028/0029/0030/0045/0047/0052、存储格式与完整需求矩阵

## 发现的问题与范围

当前 Base/Run Manifest 经临时文件、文件 fsync、rename、目录 fsync 发布。如果 rename 后目录同步失败，磁盘路径可能已经是新 Manifest，而内存仍是旧 view；简单返回 IO_ERROR 后继续写入、backup 或 orphan/reclaim 会使用不同的活动集合。全局 checkpoint、freeze、compaction 的部分 CAS/计数/分配还发生在发布之后，扩大了内存安装失败的窗口。

文件 fsync 不替代父目录 fsync，见 [Linux fsync(2)](https://man7.org/linux/man-pages/man2/fsync.2.html)。rename 的原子可见性也不是持久性证明；部分远程文件系统甚至不能用失败返回推断 rename 未发生，见 [Linux rename(2)](https://man7.org/linux/man-pages/man2/rename.2.html)。本实现保守地从尝试替换活动指针起处理不确定性，不因此宣称支持所有网络文件系统。

本轮统一五种存储发布：全局 checkpoint、范围 checkpoint、freeze、compaction、历史增补，并覆盖重开前的安全回收顺序和 Engine 写入/健康门禁。WAL 自身的所有写回错误、索引 artifact 发布、真实断电/设备错误与其他尚未完成的生产需求继续独立验收，不用此子项替代。

## 不可逆恢复隔离状态

共通 `RecoveryFence` 不依赖文件、Engine、WAL 或某一 provider。状态为 Healthy 或 RecoveryRequired(first_phase)，以 Acquire/Release 原子访问；第一次原因保留，不提供进程内 clear/retry-unfence。一次发布 capability 从 PointerReplace 开始 armed，依次进入 DirectorySync、MemoryInstall；只有完整安装后显式 complete 才正常释放。错误、提前返回、panic unwind 或遗漏 complete 的 Drop 均设置隔离状态。进程直接退出时由持久格式和恢复协议负责，不能声称 Drop 处理了进程死亡。

隔离后禁止任何后续 prepare/publish、freeze/compaction/checkpoint/history、文件回收和备份。原有已捕获 reader 及当前完整内存 view 仍可做只读查询：搬迁操作保持已提交历史，历史增补失败则仅承诺读到完整的操作前视图，不保证失败操作添加的版本可见；旧输入通过 view pin 保持存活，失败不能提前移除旧 memtable。此只读能力不代表服务 ready；readiness 必须失败。普通 I/O 错误后诊断 metrics/head 可读；panic 导致内部锁 poisoned 时，新快照与需要该锁的指标允许拒绝，原有 owned reader 和原子 publication status 不依赖该锁。不清理临时或新输出文件、不自动尝试修复，也不把目录扫描结果猜测为正确 view。

StableError 使用非自动重试的 `STORAGE_RECOVERY_REQUIRED`；HTTP 返回 503、retryable=false，提示运维修复存储后重开。它与暂时资源背压的 503/retryable=true 区分。内部不记录敏感路径/键到状态指标；phase 与需要恢复的布尔值足够定位边界，原始 I/O 错误由直接操作返回/日志保留。

## 发布与安装顺序

1. 在维护锁内固定 parent/head，生成并深度校验全部新文件，满足既有 fsync、完整历史、coverage、CRC/摘要、空间与数量约束。
2. 构造 next view/Manifest bytes/digest/next delta、检查计数器与 encoded bytes 溢出；获取 state 写锁，校验 parent/head，预留 retirement 容量。所有可预见分配/CAS 失败必须在活动指针替换前发生。
3. 创建临时 Manifest、write_all、文件 fsync。此阶段失败未尝试活动指针替换，旧 view 不变，可按现有错误处理；不可变输出仅为 orphan。
4. armed capability → 尝试 rename。任何 rename 错误保守隔离。进入 DirectorySync 并同步父目录；错误或 unwind 同样隔离。不写回旧 Manifest，不撤销已经执行的 rename。
5. 成功后 capability 保持 armed 到 MemoryInstall；在仍持有 state 写锁时安装已准备的 view/delta/retirement/计数，无新的可预见 fallible 分配/CAS。完成后显式 complete，再释放锁和进行允许的 best-effort reclaim。

维护失败不会把已经 WAL durable 并已发布的业务事务回滚。自动 freeze 若在成功业务 publish 后失败，该业务提交仍返回原成功结果并可幂等回读，同时 storage 隔离使 readiness=false，阻止下一次业务提交进入 WAL。维护是在 WAL 前 prepare 期间失败时，则候选不进入 WAL。两种时序必须分别测试。

## Engine 与恢复协议

所有 Engine mutation/维护入口通过统一 commit guard：先持有原 commit mutex，再检查 Engine ready 和 storage fence。现有六类 WAL append 保留真实 storage prepare 作为第二道 WAL 前准入。不能仅修改 `/health/ready` 而让写路径继续接受新提交；背景 index generation 操作和 backup 也使用同一 commit guard。只读操作与诊断不持有新提交 capability。

重新打开 storage 时，先按当前可见 Manifest 验证全部绑定、格式、唯一物理归属和连续 coverage；然后同步当前 Manifest 文件与 base 目录，确认“本次观察到的活动集合”具有持久性，最后才允许 startup orphan/quarantine/purge。恢复屏障失败必须退出 open，目录集合不应因回收而改变。否则重开后的回收可能删除掉一次再次崩溃后仍会被旧目录项引用的文件。文件/目录同步完成后才创建 Healthy 实例；不存在 Manifest 的空库也同步目录后再协调未引用文件。

数据库层继续按完整 storage frontier 与 WAL overlap 对拍和 tail replay，不用范围最大水位重放。进程死亡发生在 rename 前应恢复旧 Manifest；rename 后可能观察到新 Manifest。断电前目录项丢失的旧/新两种合法分支以模型/固定 fixture 对拍，但进程退出和人工恢复旧 Manifest 的测试不能冒充真实断电认证。

## 故障注入与门禁隔离

注入控制器为每实例拥有、一次性指定事件/出现次数/行为，不能使用全局环境变量影响普通生产程序或并行测试。事件覆盖 Manifest create/write/file-sync/replace/directory-sync/安装前后，以及 open 恢复屏障。测试编译支持注入错误、unwind 和不运行 Rust Drop 的进程退出；真实 process 测试使用独立 probe 可执行文件和独立数据库目录。

注入 API/probe 只在 `fault-injection` feature 或单元测试中构建，默认关闭。probe 使用 required-features，不能成为普通发布二进制；默认 CLI 没有故障控制入口。CI/default build 的硬门禁验证 fault feature 不在正常 dependency feature 集合中。额外故障构建与默认 production target 隔离，不能把带注入能力的产物当成用户可部署产物。

共通原子状态机、storage 五条发布路径、启动屏障、Engine/WAL/head/幂等、HTTP readiness/503/read-only/restart、进程崩溃恢复均需要自动化验证，Raw/adaptive 和过滤 Off/On 保持语义一致。x86-64 与 ARM64 原生 CI 同时执行默认测试、故障 feature 矩阵及独立进程测试，旧格式和 v5 双向备份门禁不删减。新文件继续低于 3000 行。

## 性能与证据口径

默认生产查询无需新增逐行/逐页原子操作；状态检查位于提交/维护准入及健康查询，guard 位于每次 Manifest 发布。不新增正常路径文件同步次数，唯一有意增加的是重开前的持久化屏障，其延迟需明确计入 open。注入 hooks 在默认构建中不分配/不查锁、不读环境。复用现有基准或增加 30 样本 healthy-admission 与 reopen 分项；真实 HDD、受控 ARM64 性能和断电/ENOSPC/介质写回失败仍是独立硬门禁。

新快照捕获需要 state 读锁，发布期间跨 Manifest 文件/目录同步持有 state 写锁，因此新捕获可能等待介质同步；已捕获 reader 的逐行读不持有该锁。准入 CPU 与独立 open 的低成本不能证明维护下点查 P99 没有回退；必须在并发/HDD 尾延迟硬门禁中单列测量。后续读视图发布优化须保留本 ADR 的不确定性隔离和唯一完整视图语义。

实施顺序：共通 fence/RAII oracle → 每实例发布器及统一安装预检 → storage 隔离与恢复屏障 → Engine commit guard/错误/metrics → 故障 feature/probe、全路径与进程/HTTP矩阵 → 性能/双架构/兼容门禁和报告。
