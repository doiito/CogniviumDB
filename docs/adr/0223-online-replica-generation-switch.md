# ADR-0223：受管只读副本在线 generation 切换与查询 lease

- 状态：Implemented；物理HDD规模与原生ARM64证据仍由发布硬门禁跟踪
- 日期：2026-09-17
- 关联：ADR-0207、0210、0213、0221、0222

## 问题

受管副本已经用不可变 generation 和原子 `REPLICA-CURRENT` 保证停服安装的一致性，但安装器与服务共用根级排他锁，HTTP 路由也在启动时永久绑定一个数据库句柄。结果是每次追赶都必须停服，且无法证明切换时的在途查询仍读取同一 generation。

在线切换不得把新 generation 在验证完成前暴露，不得让一次请求跨两个 generation，也不得为了热切换放松 lineage、term、摘要链、receiver 或数据库 head 校验。本决策只解决只读服务在线追赶；不包含 promotion、旧主隔离、同步复制、自动 failover 或 RPO=0 声明。

## 决策

### 1. 分离发布权与服务权

`REPLICA-LOCK` 继续作为唯一安装/发布锁：同一时刻只有一个 seed、installer 或 CURRENT publisher。新增稳定 inode `REPLICA-SERVICE-LOCK`，只用于排除第二个在线服务。两把锁互不阻塞，因此 installer 可在服务读取旧 generation 时构建、验证并原子发布新 CURRENT。

服务锁文件永不 unlink；打开时拒绝符号链接、非普通文件及打开句柄与路径 inode 不一致。服务持锁期间只读 CURRENT 和不可变 generation，绝不清理 staging、改写 generation 或推断目录中的最大 head。安装器仍是 CURRENT 的唯一 writer。

### 2. CURRENT 观察与候选验证

服务按有界间隔读取 CURRENT。原子 replace 使一次读取只会得到完整旧值或完整新值；读取结果随后通过 generation 名称、Manifest、完整文件 inventory/BLAKE3、receiver envelope、lineage/source/seed/term 与数据库 `verify.commit_seq` 交叉验证。

候选必须满足：

- 与当前活动 generation 完全相同：幂等，无切换；
- 或者 parent digest 等于当前 digest、receiver head 严格增加、lineage/source/seed/term 相同且 receiver revision 严格增加；term/source 变更必须先由未来的显式fencing流程处理；
- 回退、旁支、身份漂移或损坏：保留旧活动 generation，记录失败并让 readiness 反映最近一次刷新错误；绝不部分安装。

数据库打开、恢复、索引制品打开及完整 verify 全部在发布锁之外、路由切换之前完成。资源不足属于可重试背压，旧 generation 继续服务。

### 3. 每请求 query lease 与原子路由切换

活动槽保存 `Arc<Database>`、generation digest 和 installed head。HTTP service 在收到请求时只短暂读取活动槽并克隆当前 Router；Router state 内的 `Arc<Database>` 就是该请求的 generation lease。随后释放活动槽锁，因此长查询不阻塞刷新，新请求也不等待旧查询完成。

候选验证成功后，在一个极短的写锁临界区替换活动 Router 和元数据。已经开始的请求持有旧 Router/Database `Arc`，直到其 future 结束才释放；之后到达的请求只取得新 generation。任何请求都不会在执行中重新读取 CURRENT，也不会跨 generation。

服务根锁由 `Arc` 共享给所有已打开 generation 数据库，所以管理器停止或刷新线程退出不会早于仍在执行的旧查询释放根 lease。旧 generation 的物理删除由后续 [ADR-0224](0224-managed-replica-generation-reclamation.md) 单独实现：根发布锁保护 CURRENT，数据库共享/独占锁证明跨进程 lease，同文件系统私有 rename 与目录同步负责恢复隔离。

### 4. 服务生命周期与可观测性

`cogniviumd serve --access-mode read-only-replica --managed-replica` 把 `--data-dir` 解释为受管副本根，并强制使用在线管理器；未设置该显式开关的既有直接数据库目录只读服务及普通read-write服务行为不变，read-write与`--managed-replica`组合在打开前拒绝。刷新间隔必须非零且有上下界。刷新任务在 blocking pool 中完成磁盘验证，不能阻塞 Tokio worker。

切换日志至少包含旧/新 head 和 generation digest；失败日志包含稳定错误但不包含业务 payload。live 只表示进程存活；ready 只有在当前已验证 generation 可服务时为真。切换失败保留旧服务能力，不把损坏候选自动降级成空库。

### 5. 模块边界

```text
crates/replication-local/src/generation_store/
├── lock.rs          # 安装/发布排他锁
├── service.rs       # 服务排他锁、只读 CURRENT/generation reader
└── mod.rs           # 不可变 generation 验证与发布共用逻辑

src/engine/replication/install/
├── serve.rs         # 单 generation 兼容入口
└── online.rs        # 活动 generation、refresh、query lease

src/api/
└── hot_router.rs    # 每请求 Router lease 与短临界区 swap
```

算法、校验和路径安全继续复用现有 replication-local、Engine 和 common 组件，不在守护进程复制。每个文件保持在 3,000 行以内。

### 6. HDD、SIMD 与跨架构约束

稳态轮询只读取小型 CURRENT；只有 digest 变化才完整顺序验证候选 generation。候选打开和 verify 使用现有设备 I/O governor，不能在 Tokio worker 上执行，也不能并行扫描同一 HDD 制造随机寻道。切换临界区不做磁盘 I/O。

CRC、压缩、SIMD、Direct I/O 与 `io_uring` 的选择不因在线切换改变：只启用已经通过相同持久物理 HDD cold/warm、前台干扰、CPU、内存和 durability A/B 的可回退实现。x86-64 与 ARM64 必须消费相同 generation fixture、得到相同 digest/head，并分别运行在线安装、在途查询 pin、切换和重启门禁；交叉编译不替代原生结果。

## 验收门禁

1. 服务旧 generation 时在线安装新 generation，无停服且 CURRENT 原子推进。
2. 切换前开始的阻塞请求持续看到旧 head，切换后的请求只看到新 head；旧数据库在最后一个 lease 释放前不析构。
3. 同 generation 轮询幂等；多级连续切换、重启后直接打开最新 generation。
4. 损坏、回退、旁支、身份/term 漂移、资源不足和候选 verify 失败均保留旧路由。
5. 第二服务与第二 installer 分别被各自锁拒绝，但一个服务与一个 installer 可以并存。
6. 真实进程 E2E 覆盖 `serve(old) -> install(new) -> 自动 ready(new)`，并验证 HTTP 写路径仍由只读栅栏拒绝。
7. 全 workspace、all-features、strict Clippy、production build、正式文档、3,000 行、x86-64/ARM64 门禁通过；物理 HDD 结果必须明确介质，不能用 tmpfs 或页缓存结果替代。

## 不采用

- 让每个 handler 自行重读 CURRENT：会重复校验且无法形成请求级快照。
- 切换时等待所有旧请求结束：会让慢查询扩大发布延迟。
- 原地修改活动数据库：破坏 generation 不可变性与失败隔离。
- 目录扫描选择最大 head：未引用或未完整发布的 generation 不是 authority。
- 切换成功后立即删除旧目录：进程外备份/审计引用尚无完整证明。

## 实现与验证证据

实现新增稳定 `REPLICA-SERVICE-LOCK` 与只读 `LocalGenerationReader`，数据库generation的existing-only锁改为共享读锁，安装器仍独占 `REPLICA-LOCK`。`ManagedReplicaService`只在CURRENT名称变化后读取并校验完整generation，候选打开与`Database::verify`在blocking pool执行；`HotRouter`在每次call时克隆Router，使其状态中的`Arc<Database>`成为请求lease。刷新失败把共享readiness gate置为false，但旧Router仍可完成已授权读取。

持久工作盘自动测试覆盖：服务reader与publisher并存、第二服务/installer互斥、pointer-only读取字节严格少于完整generation验证、服务存活期间安装、旧lease读head=1、新lease读head=2、最后旧lease释放前服务锁不释放、重复refresh幂等，以及真实`cogniviumd`进程从head=1自动切换head=2并继续以`READ_ONLY_REPLICA`拒绝写入。完整`cargo test --workspace --all-targets --all-features -- --test-threads=4`、strict Clippy、production profile全workspace/all-targets/all-features构建、正式文档和架构门禁通过。

测试路径位于`${PERSISTENT_DIR}`持久文件系统，不使用`/tmp`或tmpfs；当前设备并非经认证的独占物理HDD，因此没有据此启用新codec、额外SIMD、Direct I/O或`io_uring`。当前提交的原生ARM64运行和跨架构generation消费仍需外部runner提供，不能由本地x86-64结果或交叉编译替代。
