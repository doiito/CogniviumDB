# ADR-0226：外部隔离约束的受管副本晋升

- 状态：Implemented；部署级外部隔离证明、逐发布边界进程退出矩阵、物理HDD和当前提交原生ARM64证据仍为开放硬门禁
- 日期：2026-09-17

## 1. 问题

受管副本已经能够从一致备份播种、连续安装 WAL package、在线切换不可变 generation，并在 lease 保护下回收旧 generation，但仍不能安全成为可写主库。直接把 `ReadOnlyReplica` 改为 `ReadWrite` 会留下三个不可接受的问题：

1. 旧主库可能继续接收写入，形成双主和不可自动合并的权威分叉；
2. 副本通常只保存最后已安装 package 的摘要，不保存主库已经安全回收的完整 package spool，因而不能把摘要冒充为本地可恢复的 source anchor；
3. 输出数据库、复制 source 状态和晋升审计若不是同一可恢复发布单元，崩溃后可能暴露一个“可打开但未完成晋升”的目录。

本 ADR 只实现技术方案 P1 的人工或外部仲裁晋升，不引入共识、自动选主或隐式跨节点写入仲裁。

## 2. 决策

### 2.1 安全模型

晋升必须通过 object-safe `PromotionAuthority` SPI。数据库向实现方提交规范化 challenge；实现方必须先完成旧主库的存储、网络或写入租约隔离，再返回绑定 challenge digest 的 authorization。内核只接受完整、未过期、字段一致的 authorization，并把它持久化到新主库。

内核不能仅凭本地文件证明远端旧主已经停止。内置人工实现只记录受信任运维主体的显式断言和外部证据摘要；部署若要求密码学签名、KMS、仲裁服务或共享存储 lease，应实现同一 SPI。文档和收据不得把“已记录隔离断言”表述为数据库自行完成了远端隔离。

challenge 至少绑定：

- 当前 generation digest 与 receiver state digest；
- 旧 lineage/source/term、installed head、最后 package digest 与 seed digest；
- 新 lineage/source/term；
- 新 seed backup Manifest digest；
- 目标实例标识和规范格式版本。

authorization 至少绑定 challenge digest、authority ID、decision ID、单调 fence token、授权时间、失效时间和外部证据 digest。所有标识和时间有明确长度/范围上限，摘要使用带 domain separator 的 BLAKE3 规范编码。

### 2.2 新 lineage 重新播种

首个生产路径不延续旧 package digest 链，而从被晋升 generation 的完整物理快照建立一个新 lineage：

1. 在持有受管根发布锁时完整校验 CURRENT generation 和数据库 head；
2. 生成或重用一个逐文件验证的不可变 seed backup；
3. challenge 绑定该 seed Manifest digest，外部 authority 完成隔离并授权；
4. 从 seed backup 创建私有目标 staging；
5. 以 `ReadWrite` 打开 staging，初始化新 replication source，要求 seed head 等于数据库 durable head；
6. 写入强绑定旧 receiver、新 seed、authorization 和 source state 的 `replication/PROMOTION.json`；
7. 完整 `Database::verify`、source 状态回读和 promotion record 回读通过后，才以 no-replace rename 发布目标目录并同步父目录。

选择重新播种的原因是：仅持有旧 package digest 不能证明旧 payload 可恢复，也不能支持新副本从已回收的历史 package 加入。新 lineage 使旧主库和旧 term 的包在身份层失败关闭；已有旧 lineage 副本必须从新 seed backup 重新播种。未来若要无缝续链，必须先实现显式 external-chain-anchor 格式、anchor 后本地 package 可恢复证明、备份恢复和 receiver term generation，再以新 ADR 和完整故障矩阵启用。

### 2.3 原子输出与可重入

- `replica_root`、`seed_backup`、`target_database` 必须是规范化、互不包含的绝对路径；目标和新 seed 默认必须不存在。
- seed backup 发布完成后即为合法、不可变的恢复资产。目标构建失败不删除它；相同请求可验证并重用它。
- 目标先构建在目标父目录内的私有 staging，保证最终 rename 不跨文件系统。
- staging 具有受控名称和绑定目标/challenge 的 owner marker；普通错误或 unwind 只删除本次 capability 拥有的 staging。进程退出留下的 staging 由后续同目标操作在取得独占 workspace lock、验证完整 namespace 和 owner marker 后回收。
- 最终发布使用 no-replace rename。若目标已经存在，只在完整 promotion record、source 状态、数据库 head 和 challenge 全部一致时返回幂等成功；任何不同内容均冲突，禁止覆盖。
- rename 之后、父目录 sync 之前的错误属于发布结果不确定，返回稳定的 reopen/reconcile 错误；调用方必须按目标完整验证结果，不得创建第二个同身份主库。

### 2.4 持久审计与备份

`PROMOTION.json` 是版本化、deny-unknown-fields、带 canonical digest 的控制文件。它包含：

- 来源 generation/receiver 身份；
- 新 seed 与 source 初始状态；
- authorization 的全部非秘密字段；
- promotion/challenge digest。

source runtime 打开时若该文件存在，必须交叉验证新 seed、source 身份和初始 head；数据库备份必须把它和 `SOURCE.json` 一起纳入强摘要文件清单。恢复后重复执行同一验证。审计文件不包含私钥、Bearer 或原始外部凭据。

### 2.5 锁顺序与服务行为

锁顺序固定为：受管 replica root 发布锁 → CURRENT/full-generation proof → 数据库一致读/备份 lease → 外部 authority 调用 → 目标 workspace → 目标数据库/source control。外部 authority 调用前必须释放源数据库内部短期锁，但受管 root 锁继续固定 CURRENT。

在线只读服务可继续持有旧 generation 的查询 lease；它不能修改 generation，因而不阻止从不可变 CURRENT 取快照。管理员仍应停止或下线旧只读 endpoint，避免客户端误把旧数据当作新主库的最新读取。

### 2.6 性能与资源治理

晋升是低频灾备路径，安全优先于避免第二次顺序复制。实现必须：

- 复用 Backup 的流式、容量预留、顺序 I/O、逐文件 BLAKE3 和 fsync 协议；
- 不把数据库或文件清单全量载入无界内存；
- 在相同设备上使用顺序 copy，禁止未经证明的 hard-link 写时共享；
- 公开复制字节、文件数、source head、seed digest 与总耗时；
- 不因虚拟盘或 `/tmp` 结果默认启用 Direct I/O、`io_uring`、新压缩或额外手写 SIMD。

后续优化可比较 reflink、受证明的 clone API 或并行大文件复制，但必须保持 seed 不可变、目标写入隔离、容量账本和最终读回不变量。

## 3. 失败关闭条件

以下任一情况不得发布可写目标：

- CURRENT 在固定期间改变，或 generation/receiver/database head 不一致；
- seed backup 文件、Manifest 或 head 不一致；
- authority 拒绝、超时、过期、返回错误 challenge 或无效 fence token；
- 新 lineage/source 与旧身份相同，或新 term 不符合 fresh-lineage 规则；
- 任意路径重叠、符号链接、特殊文件、未知 staging 成员或容量不足；
- source 初始化、promotion record、备份恢复、完整 verify、rename 或目录 sync 失败；
- 已存在目标与请求不能逐字段证明幂等。

## 4. 验证门禁

实现完成至少需要：

1. API 单元测试覆盖 challenge/authorization canonical digest、边界、过期、篡改和跨架构确定性 fixture；
2. 本地控制测试覆盖 promotion record 首次发布、幂等、冲突、损坏、备份文件证明及逐发布阶段故障；
3. Engine 集成测试覆盖 head>seed 的真实受管副本、完整 seed、授权、可写目标、首个新提交、首个新 package 和新副本重新播种；
4. 负路径覆盖未隔离、CURRENT 变化、路径重叠、目标已存在、seed 损坏、source 冲突及发布不确定；
5. 独立进程 E2E 证明旧 lineage package 被新副本拒绝，晋升目标可重启、备份、恢复和继续复制；
6. 全 workspace test、strict Clippy、production build、正式文档和单文件 3,000 行门禁；
7. 原生 x86-64 与 ARM64 对 challenge、promotion record、seed/source package 的双向消费作为发布硬门禁。

物理 HDD cold/warm、真实设备错误/断电、长期 failover drill 和外部 authority 的部署级隔离证明仍需单独留证，不能由普通 CI 或 tmpfs 测试替代。

## 5. 非目标

- 不实现自动故障检测、自动选主、quorum 或共识日志；
- 不尝试合并两个可写主库的分叉；
- 不声称本地 authorization 文件本身能关闭远端进程；
- 不在缺少旧 spool/anchor 证明时延续旧 package 链；
- 不把 replica lag 隐藏为同步复制或零 RPO。

## 6. 实现与验证证据

协议层已交付object-safe `PromotionAuthority`、规范challenge/authorization/record和带domain separation的BLAKE3摘要；本地source control以容量、父内存和设备I/O治理的create-new/fsync/no-replace协议发布不可变`PROMOTION.json`，启动与备份均交叉验证它和当前source seed。Engine把晋升拆入独立`install/promotion`模块，使用稳定目标锁、owner marker私有workspace、崩溃残留收敛、路径不重叠、seed精确物理计划绑定、授权发布前二次校验、CURRENT二次fence及目标完整回读。CLI要求显式旧主隔离确认并输出版本化机器回执。

持久`${PERSISTENT_DIR}`集成测试从head=1播种、连续安装到head=3后晋升，验证新lineage首个写入和package从head=4连续发布，旧lineage分叉package被新副本以`REPLICA_SOURCE_MISMATCH`拒绝；同一决策在目标继续写入后仍可幂等确认。晋升后的备份可直接重开，promotion record、source identity和head保持一致。负路径覆盖authority拒绝、路径重叠、既有不完整目标、损坏seed、并发目标锁、合法crash workspace回收和未知owner零删除失败关闭。独立CLI进程E2E覆盖seed、安装、验证、晋升、新旧lineage拒绝/接受和晋升后写入。

完整命令与证据边界记录在[受管副本晋升验证](../REPLICA_PROMOTION_VERIFICATION.md)。本阶段没有用虚拟持久盘结果冒充物理HDD认证，也没有把人工确认文件表述为远端旧主隔离证明；自动选主、quorum、共识和同步复制仍不属于本实现。
