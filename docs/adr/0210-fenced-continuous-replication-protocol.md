# ADR-0210：带来源、任期与连续性证明的增量复制协议

状态：Accepted for implementation

## 背景

ADR-0207提供不可绕过的只读角色，ADR-0208提供经验证的初始快照种子，但两者之间没有增量连续性协议。直接复制
活动WAL文件不成立：尾段可能正在追加，retention可改变可用前缀，文件名不能证明数据库来源，旧主也可能在提升后
继续产生字节。接收端若就地覆盖正在服务的目录，还会让查询观察到跨提交或半发布状态。

本决策定义异步、单主、只读副本的连续增量协议。它不把异步复制描述成RPO=0，也不实现自动选主或共识。

## 决策

### 1. 持久复制身份

显式启用复制时，主库在独立控制目录耐久发布不可变`lineage_id`、当前`source_id`和单调非零`term`。初始化来自一次
已验证快照，其种子描述符固定：备份manifest摘要、base commit、lineage、source、term。普通数据库打开不隐式创建
身份；缺少或冲突时复制入口失败关闭。

每个增量包都绑定`lineage_id/source_id/term`。接收端只接受同lineage、同当前source且term不回退的包。提高term必须
由显式控制面操作完成，并携带上一个已安装head和package digest；本协议不能自行判定旧主已隔离。旧term永远不能
覆盖新term状态。

### 2. 不可变增量包

包格式由provider-neutral envelope和有界payload组成：

- format/version、lineage、source、term；
- `first_commit_seq`、`last_commit_seq`、record count；
- seed manifest digest与base commit；
- previous package digest，首包绑定seed digest，形成单向摘要链；
- canonical durable record frames、payload长度/BLAKE3；
- 固定上限页目录，每页保存序号、覆盖区间、encoded/decoded长度、codec和CRC-32/ISO-HDLC；
- envelope自身的canonical摘要。

提交覆盖必须非空、连续且每条物理序号等于record commit sequence。导出在一致读屏障下固定WAL head，流式访问保留
WAL；请求的起点早于retention anchor时返回稳定`REPLICA_RESEED_REQUIRED`，不得猜测或从当前内存状态补造历史。
已发布包不可变，同一身份和区间重复导出必须得到相同摘要。

### 3. 资源、CRC与压缩

导出和接收均使用caller-owned内存与device-I/O governor，先验证配置、目录和容量，再创建私有staging。大payload
保持顺序流式读写；页CRC使用共通runtime dispatch，在x86-64/ARM64的`auto`策略下可选择已经自检的硬件内核，
持久字节与portable实现完全相同。

默认codec为Raw。压缩通过现有版本化page-codec SPI表达，只允许已注册、跨架构确定且有decoded长度/膨胀比上限的
算法。是否默认启用必须由目标物理HDD上的冷热缓存、queue depth、前台干扰、x86-64/ARM64 CPU和恢复P99证据决定。
io_uring或Direct I/O同样只能在独立A/B证明收益且不破坏短I/O、取消、fsync和错误边界后启用。

### 4. 接收、断点续传与原子安装

接收分为四层，禁止就地修改正在服务的generation：

1. **下载暂存**：以package digest命名私有temporary；断点只记录已完整验证的页，恢复时重验envelope和最后一页，
   不信任远端offset声明。
2. **完整验证**：验证来源/term/seed、摘要链、区间连续性、每页CRC/codec和每条record commit；任何失败不推进状态。
3. **离线generation构造**：从当前已验证副本generation复制到新的私有generation，按原物理顺序把record追加到其
   WAL并sync，再用正常恢复路径重建权威状态、Storage和派生索引，执行数据库verify及目标head核对。
4. **发布**：先耐久写入新generation及replication state，再以no-replace generation目录和原子CURRENT替换发布，
   最后sync父目录。服务侧的在线切换与query lease由后续ADR定义；在此之前安装要求副本服务停止且持有独占锁。

接收状态至少保存installed head、term、last package digest、seed digest和generation identity。重复包在全部字段一致时幂等；
相同区间不同摘要、gap、overlap、term回退、来源变化、seed变化或目标head漂移全部失败关闭。

### 5. 传输SPI与安全边界

协议核心只依赖`PackageSource`/`PackageSink`，本地目录spool是首个实现，用于功能、故障和介质验证。网络实现必须另行
提供双向认证、传输加密、授权、重放窗口、速率限制和凭据轮换；不能把路径访问等同于网络安全。

低基数指标公开source/term、exported/received/installed head、lag commits/seconds、last package digest前缀、重试/校验
失败和reseed-required。日志不得输出payload、凭据或完整业务ID。

## 模块边界

```text
replication-api
├── identity / seed / batch descriptors
├── continuity and term validator
└── source/sink SPI

replication-local
├── bounded package encoder/decoder
├── governed spool publisher/receiver
├── verified-page resume ledger
└── offline generation installer

Engine adapter
├── consistent WAL range source
├── canonical DurableRecord validation
├── recovery/verify of private generation
└── access-mode and exclusive-lock enforcement
```

包编解码、连续性验证和传输不依赖Engine业务模型；Engine adapter负责把opaque record交给现有WAL/恢复权威。这使未来
对象存储或流传输provider可替换，而不复制任期、摘要链和发布状态机。

## 验收门禁

1. seed head之后的多段、空轮询、跨checkpoint/retention边界导出；历史已回收时明确要求reseed。
2. gap、overlap、重排、截断、页/目录/envelope篡改、旧term、错source/lineage/seed和同区间异摘要全部失败关闭。
3. 每个写入、sync、rename、CURRENT发布和状态发布故障点均只恢复到旧或完整新generation；重复安装幂等。
4. 停服安装后只读副本查询达到精确目标head，写栅栏和WAL只读不变量保持。
5. 下载中断从最后完整验证页继续；内存、容量、I/O、deadline和取消均有硬上限且失败后reservation归零。
6. package字节、portable/hardware CRC和Raw codec在原生x86-64/ARM64互认；两边必须实际运行，不接受标签模拟。
7. production E2E覆盖seed→至少三批增量→重启/重复包→安装→只读查询→备份/restore。
8. 性能报告只在持久目标盘生成；物理HDD认证必须包含cold/warm、queue depth 1/2/4、前台查询干扰和fsync延迟。

## 未关闭范围

- 在线CURRENT切换、query lease与旧generation回收；
- promotion、旧主隔离的外部fencing执行、自动failover与同步复制；
- 网络传输实现、跨区域安全、对象存储一致性和带宽治理；
- 共识、多写、分片和跨分片事务。

因此完成本ADR也只提供可验证的异步追赶数据面，不等同于完整自动高可用。
