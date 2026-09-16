# ADR-0207：只读副本内核写栅栏

状态：Accepted

## 背景

异步只读副本必须先具备一个不能被 HTTP 路由、后台维护任务或嵌入式调用绕过的写栅栏。只在服务层隐藏写
路由并不充分：库调用仍可提交，定时维护也可能推进 WAL、Storage、Catalog 或索引 generation。另一方面，
恢复、完整校验和一致快照需要取得与 writer 相同的串行屏障，但不应因此被误判为业务写入。

本 ADR 只关闭副本实例的内核只读边界，不声称已经完成传输、自动提升、同步复制或故障切换。后续复制控制面
只能把经过完整验证的不可变 generation 交给本模式打开，并必须另外实现 source identity、连续提交、滞后、
fencing token 和原子 CURRENT 发布。

## 决策

### 1. 显式访问模式

`DatabaseConfig` 增加默认 `ReadWrite`、可选 `ReadOnlyReplica` 的 `DatabaseAccessMode`。模式在打开实例后不可
修改，也不从数据库目录内的非权威文件推断。服务进程通过显式 CLI/环境配置选择模式。
只读模式要求目录和格式标识已经存在，并在创建目录、LOCK 或 WAL 之前失败关闭；空路径不能被初始化为新主库。

### 2. 两类串行屏障

- `lock_commit` 是所有业务写、维护发布和 checkpoint 的唯一准入点。在检查 WAL/Storage 健康之前和取得互斥
  锁之后都检查访问模式；只读副本稳定返回 `READ_ONLY_REPLICA`，不触碰 WAL、Storage 或索引制品。
- `lock_consistent_read` 只用于需要固定 writer head 的只读操作，包括 verify、backup 和磁盘权威分页快照。
  它仍检查 WAL/Storage/恢复状态并取得同一个互斥锁，但不要求写权限。

双重检查避免未来动态 role/fencing 扩展在等待互斥锁期间产生 TOCTOU。当前模式不可变，但保留同一不变量。

### 3. 服务与可观测性

服务启动参数 `--access-mode read-only-replica` 将模式传入内核，并禁止启动索引维护循环。`/health/ready` 表示
实例可安全服务读取，不等同于可写；metrics 同时公开 `access_mode` 和 `writable`。所有写路由保留协议形状，
但在内核返回 HTTP 409、稳定 code `READ_ONLY_REPLICA`，便于调用方停止无意义重试。

### 4. 故障与性能边界

拒绝发生在任何持久写入和大对象构造之前，正常读路径不增加原子操作、系统调用或磁盘读取。只读 verify 与
backup 仍按原有 I/O governor、内存预算和完整性规则执行。打开副本 generation 可能执行恢复期 namespace
协调；复制控制面必须独占该 generation，不能把正在被上游修改的目录直接打开。

## 验收

1. 默认模式保持原有读写行为和字节格式。
2. 只读副本可查询、verify、backup，readiness 为 true，metrics 明确不可写。
3. 业务提交、checkpoint 和维护入口均以同一稳定错误拒绝，拒绝前后 head、WAL snapshot 和可见结果不变。
4. HTTP 读取成功，HTTP 写入返回非 retryable `READ_ONLY_REPLICA`。
5. x86-64 与 ARM64 执行相同合同测试；原生结果必须来自对应 runner，交叉编译不能替代。

## 未关闭范围

- 初始 snapshot、连续 WAL shipping、断点续传和远端传输认证；
- primary identity、term/fencing token、人工提升和旧 primary 隔离；
- 在线 generation 切换、查询 lease、滞后 SLO 和回收；
- 同步 RPO=0、自动 failover、共识或分片。

因此需求矩阵中的“高可用/只读副本/分片”仍为 Partial，不能将本 ADR 描述成生产 HA 已完成。
