# ADR-0224：受管副本多代追赶与 lease-safe generation 回收

- 状态：Implemented；物理HDD规模与原生ARM64证据仍由发布硬门禁跟踪
- 日期：2026-09-17
- 关联：ADR-0207、0210、0221、0223

## 问题

在线只读副本已经可以验证并切换到 `REPLICA-CURRENT` 指向的新 generation，但还有两个直接影响生产正确性和 HDD 容量的问题：

1. installer 可以在一次服务轮询之间连续发布多个 generation。若服务只接受“候选 parent 等于活动 digest”，就会在合法的 `g1 -> g2 -> g3` 上因为只观察到 `g3` 而永久拒绝追赶。
2. 切换后的旧 generation 继续占用完整数据库空间。只凭当前进程中的 `Arc` 数量删除并不安全，因为另一个只读进程、备份或管理工具仍可能持有旧数据库；永不删除又会使有限 HDD 容量最终耗尽。

本决策只回收受管副本根中的非当前 generation。它不回收 source package，不替代 backup/legal-hold 保留策略，也不允许未使用数据库锁协议的外部程序直接引用内部路径。

## 决策

### 1. 变化时解析完整祖先链

稳态仍只读取有界 `REPLICA-CURRENT`。只有名称变化时，reader 才读取当前 generation，并沿 Manifest 的完整 `parent_generation_digest` 反向追溯到活动 generation：

- generation 名称包含完整 head 和 digest 前缀。reader 对有界目录只扫描名称，并只打开与所需 parent digest 前缀匹配的 Manifest；完整 digest 必须精确相等，前缀碰撞不能被接受。
- 当前末代执行既有 Manifest、文件 inventory、BLAKE3 和 receiver state 验证，并在成为活动路由前打开数据库执行完整 `Database::verify`。中间代只验证由完整 parent digest 认证的 Manifest/receiver 链，不读取未使用的 payload；该层级区分由 ADR-0225 固化，不能把 Manifest proof 冒充 payload scrub。
- 正向链上每一步必须保持 lineage/source/seed/term，head 与 receiver revision 严格增加，并且 parent digest 精确连接。
- 找不到活动祖先、出现环、重复 digest、回退、旁支、身份漂移或 CURRENT 在验证期间再次改变时，保留旧路由并失败关闭。

服务可以一次把路由从活动 `g1` 切到已完整证明的 `g3`。未成为活动数据库的中间 `g2` 随后也属于可回收非当前代。

### 2. 三层回收资格证明

回收器必须持有 `REPLICA-LOCK`，因此它与 seed、installer、CURRENT publisher 串行，但仍可和在线服务并存。每个候选按以下顺序证明：

1. 在线服务把其活动 generation 名称作为 expected-current fence 传给回收器；回收器取得根锁后重读 `REPLICA-CURRENT`，若二者不等则以 `REPLICA_RECLAIM_REFRESH_REQUIRED` 零删除延期。这同时封住服务尚未消费中间代和检查后 publisher 推进的竞态。
2. 重新读取并验证 CURRENT 指针与 Manifest；CURRENT 指向的 generation 永不进入候选集合。
3. 对完整 namespace 做删除证明：验证候选 Manifest、真实目录/常规文件、精确路径与长度，并以 generation 目录名、完整 generation digest、receiver identity/head 绑定本次删除对象。回收不读取待删 payload、不声称完成内容 scrub；未知、符号链接、特殊成员或 shape 不符使整次操作在任何 rename 前失败。
4. 以 existing-only/no-follow 方式打开候选 `database/LOCK`，核对路径与打开句柄 inode，并尝试独占锁。任一数据库实例以共享锁持有该文件时，本候选只记为 `lease_skipped`，不等待、不 rename、不影响其它候选和服务 readiness。

进程内 Router/Database `Arc` lease 和跨进程只读数据库都持有同一个共享数据库锁，因此最终安全判据不是弱引用猜测，而是内核锁。新读者在回收器取得独占锁后要么因锁冲突失败，要么在 rename 后因路径不存在失败；不能获得一个已批准删除的新 lease。

### 3. 同文件系统隔离、耐久删除与恢复

通过证明的候选从 `generations/<name>` 原子 rename 到 `staging/gc-<name>-<uuid>`。回收器保持数据库独占锁直到 rename 完成，并依次执行：

1. rename；
2. sync `generations/`；
3. sync `staging/`；
4. 递归删除私有 GC 目录；
5. 再次 sync `staging/`。

`staging/` 与 `generations/` 由同一个受管根创建，禁止跨设备回收。服务 reader 不枚举 staging，因此中途退出不影响 CURRENT 或查询。下一次取得发布锁的 store 在处理安装前，先验证 `gc-*` 只对应严格格式的私有真实目录，再删除并同步；未知、符号链接或特殊项一律失败且零删除。

回收操作有显式 `max_generations` 上限，目录总量继续受 `max_inventory_entries` 限制。收据报告扫描数、候选数、回收数、lease skip、文件数和逻辑字节；不把逻辑 Manifest 字节宣称为 leaf-device 实际写入或释放空间。

### 4. 服务调度与失败语义

`ManagedReplicaService` 提供显式有界回收入口。`cogniviumd --managed-replica` 在同一个串行维护任务中按独立刷新/回收截止时间调度 blocking 工作，不能在 Tokio worker 上扫描或删除目录；每轮最多回收配置数量。两个截止时间同时到达时先刷新再回收，慢 HDD 操作从完成时重新计时，不形成追赶突发。

- installer 正持有发布锁：本轮回收记录可重试冲突并退出，不能阻塞刷新或把 ready 置 false。
- lease skip：正常状态，不告警为损坏；后续轮次重试。
- 损坏、未知 namespace、I/O 或同步失败：记录稳定错误，保留查询路由；不能把删除失败冒充回收成功。
- `0` interval 显式关闭自动物理回收，便于外部审计/保留策略接管；默认启用保守低频回收。

刷新与回收使用同一个本地设备 governor 的 maintenance class。对单 HDD 不并发启动多个 generation 删除流；切换的候选验证优先于空间回收。

### 5. 模块边界

```text
crates/replication-local/src/generation_store/
├── service.rs       # CURRENT 观察与多代祖先链解析
├── reclamation.rs   # 跨进程 lease 证明、隔离删除、恢复
└── mod.rs           # store 协调与共用 Manifest/inventory 验证

src/engine/replication/install/
└── online.rs        # 链验证、活动路由与有界回收入口
```

低层不依赖 Engine，Engine 不复制文件格式、锁或删除算法。所有新增文件和既有修改继续受单文件 3,000 行硬门禁。

### 6. HDD、CRC、压缩和双架构边界

稳态轮询仍只有 CURRENT 小读；多代解析只在指针变化时发生，先扫描目录名，中间祖先只读有界 Manifest，最终候选才完整打开。回收只做 metadata/Manifest namespace proof，不读取待删 payload、不重写旧数据库、不重新压缩，也不为删除生成大索引；rename 和目录同步是耐久边界，递归 unlink 属低优先级维护 I/O。Merkle 的适用与非适用边界见 ADR-0225。

该能力不改变 CRC、压缩、SIMD、Direct I/O 或 `io_uring` 默认。任何新内核仍须通过相同物理 HDD cold/warm、前台 query/checkpoint 干扰、CPU、内存、恢复和 P95/P99 对照。x86-64 与 ARM64 必须分别运行多代追赶、共享锁 lease skip、故障/退出恢复，并互换相同 generation；交叉编译不能替代原生证据。

## 验收门禁

1. 服务在 `g1` 时 installer 连续发布 `g2`、`g3`，一次 refresh 验证认证 Manifest 链、完整验证 `g3` 并切换；缺失或 Manifest 损坏的 `g2` 仍使服务留在 `g1`。
2. 当前代永不回收；旧请求或另一进程持有旧代共享数据库锁时返回 lease skip，释放后下一轮才回收。
3. 未被服务打开的中间代可以回收；回收结果受期望名称与完整 digest 绑定。
4. rename、两个目录同步、remove 和最终同步的 Error、panic、独立进程 exit 后，CURRENT 始终可打开，重启协调只清理合法私有 GC 项。
5. 未知、符号链接、特殊 staging/generation 项在任何删除前失败；一次失败不删除其它未证明项。
6. 真实进程 E2E 覆盖在线 `g1 -> g3`、外部旧代 reader pin、释放、自动物理回收和重启 verify。
7. 全 workspace/all-targets/all-features 测试、strict Clippy、production build、正式文档与架构门禁通过；物理 HDD 和原生 ARM64 报告缺失时认证继续关闭。

## 不采用

- 仅依赖 `Arc::strong_count`：不能发现其它进程或独立工具。
- 按年龄或目录最大 head 直接删除：目录不是 CURRENT authority，年龄也不证明无引用。
- 先 unlink 文件再检查锁：懒打开的 reader 会得到部分数据库。
- 在 `generations/` 留下私有 GC 名称：服务启动的权威 namespace 校验会被不必要地耦合到回收恢复。
- 每次 CURRENT 轮询扫描全部 Manifest：会把稳定热路径退化成 HDD 元数据扫描。

## 实现与验证证据

实现新增独立 `generation_store/reclamation.rs`，以根发布锁、expected-current fence、完整 namespace 删除证明、候选数据库独占锁、同文件系统私有 rename 和双目录同步完成有界回收。store 启动先验证全部 staging 项再清理规范 `install-*`/`gc-*`，未知或特殊项不会因遍历顺序造成部分删除。服务端多代解析只在 CURRENT 变化时扫描 generation 名称，并按完整 parent digest 读取实际祖先 Manifest；守护进程刷新与回收由同一串行 blocking 维护任务按两个独立截止时间执行。

自动化覆盖 `g1 -> g2 -> g3` 一次追赶、中间 Manifest 缺失拒绝、同长度中间 payload 损坏不被误报为已 scrub、最终代完整验证、expected-current 零删除延期、当前代保护、进程内和独立进程共享锁 lease skip、未打开中间代回收、释放 lease 后重试、五个回收耐久边界的 error/panic/独立 `exit(86)` 恢复，以及真实 `cogniviumd` 进程在线追赶到 head=3、保留外部 pin、释放后自动删除和写栅栏。测试工作目录位于 `${PERSISTENT_DIR}` 持久文件系统，不使用 `/tmp` 或 tmpfs。

当前设备仍不是经认证的独占物理 HDD，本地执行也不能替代原生 ARM64 与双向 fixture 消费；因此本实现没有据此切换默认 codec、增加手写 SIMD、Direct I/O 或 `io_uring`。
