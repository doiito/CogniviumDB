# ADR-0506：可热切换授权快照与私有凭证文件来源

- 日期：2026-10-14；状态：Implemented / L2 and production daemon E2E passed
- 承接：原方案23.2、23.4和32.3，ADR-0085、ADR-0341、ADR-0350
- 范围：daemon静态API凭证的安全文件装载、单调热更新、撤销传播和故障关闭；不把本项
  冒充mTLS/OIDC、签名短期token、数据静态加密或KMS轮换

## 问题与当前证据

请求层已有object-safe `AuthorizationProvider`、细粒度action、policy generation、
security-context digest和pre-body授权，但`cogniviumd serve`只接受
`--api-keys`/`COGNIVIUM_API_KEYS`字符串并在启动时解析一次。这带来三个生产缺口：

1. secret可能出现在进程参数、环境快照、编排诊断或dump中；daemon没有私有文件来源；
2. 撤销或轮换必须重启，无法满足ADR-0341/0350定义的真实daemon轮换场景；
3. managed-replica可切换整个Router，但把授权轮换也做成Router重建会形成两个独立交换
   所有者，可能由较晚的数据库代际切换重新装回旧授权配置。

本单元应建立可复用的授权快照控制面，而不是把文件轮询写进handler或复用HotRouter。
请求热路径不得读取文件、联网或解析配置。

## 决策

### 1. 可热切换的provider包装器

API模块新增`ReloadableAuthorizer`，实现既有`AuthorizationProvider`并持有一个完整、
不可变的`SharedAuthorizer`快照。控制面只有三种原子操作：

- `activate(candidate)`：候选完整构造后，只有其非零`policy_generation`严格大于当前代次
  才交换；旧`Arc`由已取得租约的请求自然持有到结束；
- `mark_unavailable()`：不删除最后良好快照，但之后的新授权统一返回稳定、可重试的
  `AUTHORIZATION_PROVIDER_UNAVAILABLE`，绝不回退legacy owner；
- `recover_same_snapshot()`：文件内容逐字节身份仍等于最后良好发布时，只恢复可用状态，
  不伪造一次新代次或重置计数。

每次`authorize`只在短临界区克隆一个快照，释放锁后执行provider。故一个授权调用只看
一个代次；已完成授权并取得principal的在途请求按原快照完成，新请求只看交换后的快照。
双人审批若恰跨交换，既有“相同policy generation”复核必须拒绝混代组合。

锁中毒、显式不可用和无活动快照都失败关闭。包装器聚合跨代次的低基数授权计数，并新增
reload success/failure、当前generation和available；切换不能让历史失败计数归零。
`/health/ready`除数据库/副本状态外还检查authorizer availability，`/health/live`保持匿名
存活探针。provider不可用时业务请求返回503和`Cache-Control: no-store`，而不是把所有
凭证伪装成401。

### 2. 私有配置文件来源

`serve`增加`--api-keys-file`/`COGNIVIUM_API_KEYS_FILE`，与现有`--api-keys`严格二选一。
文件路径必须为绝对UTF-8路径；目标必须是非符号链接普通文件，Unix权限必须精确为
`0400`或`0600`。以`O_NOFOLLOW|O_CLOEXEC`打开后复核路径与fd的device/inode身份，限制
最大8 MiB，只接受UTF-8、无内嵌控制字符的单一配置，可去除一个末尾LF或CRLF；读取前后
复核device/inode/size/mtime/ctime，变化即拒绝本次快照。错误、Debug、日志、metric和
报告不得包含配置内容、token、token摘要或完整文件路径。

初次文件读取和解析在开库、监听前完成，失败阻止启动。既有字符串来源为兼容路径，继续
支持但不可热更新；运维文档明确生产部署优先文件来源，且字符串来源可能受宿主进程参数/
环境可见性影响。

### 3. 有界轮询与发布协议

文件来源使用低频metadata轮询而非平台专属通知，默认1秒，可配置范围250毫秒～5分钟。
轮询只比较有界文件身份；身份未变且provider可用时不读取内容。身份变化或当前不可用时，
在blocking线程执行安全读取和完整`ApiKeys::parse`，然后：

- 内容与最后良好内容的进程内摘要相同：只更新文件身份并恢复可用；
- 内容不同且generation严格增加：原子activate并更新最后良好内容摘要/身份；
- 缺失、链接、权限错误、读取竞态、超限、解析失败或代次不递增：立即
  `mark_unavailable`，保留旧快照仅供已经取得租约的在途请求，不供新请求使用。

控制面摘要只在进程内用于内容相等判断，不记录、不导出、不作为凭证。操作员发布新配置
时必须在同目录建立私有临时文件、写入并同步、原子rename到固定路径、再同步父目录；
daemon只读不代替编排系统完成发布耐久性。非原子原地写可能短暂触发拒绝服务，但绝不
接受半写配置；后续合法更高代次可恢复。

轮询任务从上次完成时刻安排下一次，不追赶积压；一次只允许一个读取/解析。请求路径没有
文件I/O、网络I/O、sleep或用户输入派生cache。这里没有适合`io_uring`、压缩或自定义
SIMD的吞吐热点。

### 4. 与Router和副本切换解耦

普通daemon和managed-replica的所有Router共享同一个`ReloadableAuthorizer` trait
object。副本generation切换只替换Database lease并复用该对象；授权轮换只替换对象内部
provider快照，不重建Router。因此任一切换顺序都不能复活旧数据库代际或旧凭证。

保留现有`router(Database, ApiKeys, ...)`和静态provider构造器供嵌入式兼容；新增公共
authorizer+readiness构造器供daemon组合，handler和Engine不依赖文件、轮询或CLI。

## 模块设计

```text
src/api/reloadable_authorizer.rs
  provider快照、单调activate、不可用状态、跨代metrics和并发合同
src/bin/cogniviumd/authorization_reload.rs
  CLI选项、文件身份、轮询状态机、任务生命周期和脱敏日志类别
src/bin/shared/secret_file.rs
  可复用的有界私有UTF-8文件快照读取；现有单token读取保持兼容
src/bin/cogniviumd/managed_replica.rs
  复用SharedAuthorizer，不拥有静态ApiKeys
src/api.rs / src/bin/cogniviumd.rs
  只做模块接线，不承载解析或轮询细节
```

新增文件和所有现有文件继续小于3,000行；`api.rs`当前接近上限，禁止把控制状态机回填
其中。文件读取与provider切换分别可替换，未来OIDC/mTLS/KMS来源可提交完整provider
快照而无需修改handler。

## 验收门禁

1. provider并发合同：代次单调、旧/相等代拒绝、不可用默认拒绝、恢复、锁/错误路径、
   计数不回退；barrier证明在途调用持旧快照、新调用只见新快照。
2. 文件合同：相对路径、symlink、目录、非`0400/0600`权限、非UTF-8、控制字符、
   超8 MiB、读取中身份变化和无有效授权条目的配置均拒绝且不泄密；单个LF/CRLF通过。
3. 状态机合同：metadata不变零内容重读；原子替换更高代成功；相同内容只恢复；不同内容
   同代/回退代、缺失和破损进入不可用；修复为更高代后恢复。
4. API合同：provider不可用时ready为503，受保护路由在body前返回可重试503且无DB副
   作用；live仍200；metrics只含有界计数和generation/availability。
5. 真实daemon E2E：`0600`文件启动，旧key成功；原子发布N+1后新key成功、旧key 401；
   发布坏文件后ready和业务503；发布N+2恢复；重启后只接受N+2。日志和收据经秘密扫描。
6. managed-replica组合：数据库代际切换与凭证N→N+1两种顺序均收敛到新Database+新
   provider，不复活旧key；正常静态字符串模式回归不变。
7. L2执行相关单元/API/daemon E2E、strict Clippy、默认构建、规定GCC ARM64交叉和静态
   门禁；形成新稳定候选后再执行L3，不为本单元每次小改重复全量回归。

## 保留边界

本单元只让现有静态摘要key具备安全装载、单调轮换和可证明撤销传播。它不实现TLS/mTLS、
SPIFFE、OIDC/JWT签名验证、远程policy service、对象/关系级ABAC、planner rewrite、
envelope encryption、KMS/HSM、外部WORM审计、break-glass或渗透测试。API credential
轮换不得记作数据密钥轮换；这些原方案安全验收项继续独立开放。
