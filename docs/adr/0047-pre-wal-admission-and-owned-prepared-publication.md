# ADR 0047：WAL 前 admission 与可消费的预备发布凭证

- 状态：Implemented；本地功能/E2E 通过，发布仍受双架构 CI 与完整生产认证约束
- 日期：2026-09-09
- 关联：ADR-0045/0046；严格提交、快照隔离、共享保留预算、模块化与双架构门禁

## 问题与最终要求

当前 `StorageEngine::prepare` 只验证并复制 MutationBatch，`publish` 在收到 durable receipt 后才分配 MVCC 行和 AVL 路径。长期 snapshot 保留旧节点时，新增 retained hard limit 可在 WAL append/sync 成功后拒绝 publish。Engine 随后只能 not-ready、拒绝落后 authority 读取/后续提交并重开重放；这不是合理的正常容量反压位置。

本轮要求：所有可预判的 delta 语义、行数、logical bytes、retained allocation admission 在 WAL 前完成；成功 prepare 必须拥有发布所需的真实候选树，不只是检查瞬时 free bytes。receipt 后安装不得再次 apply、复制全部 batch/payload 或申请 delta 预算。prepared Drop 撤销未提交候选且归还额度，不改变提交序号、WAL、对象、索引或幂等状态。真实 WAL I/O、锁损坏、程序错误和后续索引/文件维护失败仍须单独处理，不能宣称所有 post-commit 故障被消除。

## 计划与模块

1. `common/exclusive.rs`：安全可复用的 owned exclusive permit。AtomicBool CAS 获取、Drop Release 释放、非 Clone、可跨线程移动、可核对归属；不依赖存储/业务，不持有不可 Send 的 std MutexGuard。
2. `storage-api`：PreparedWrite 改为不可复制的 provider 私有发布能力，暴露 mutation_count、目标 commit_seq 和 object-safe owned type erasure；删除要求保留完整 MutationBatch 的 getter。接口处于 Preview，明确 Rust SPI 源码兼容变更；HTTP 请求/响应成功契约与持久格式不变。
3. `storage-local/transaction.rs`：集中预备、候选构造、凭证验证、一次性安装和取消生命周期。LocalStorage 保留原 maintenance mutex，另有唯一 prepared permit；所有改变文件/活动 view 的公开操作检查 permit。pending 期间新 prepare、flush、compaction、checkpoint、history migration、reclaim/backup admission 以可重试 busy 拒绝，不无限等待调用者完成凭证；snapshot/head/metrics 继续读取已发布状态。
4. Engine 继续使用 provider-neutral prepare→WAL→publish 顺序，所有六个提交入口共享同一封装；增加 prepared commit_seq 与 durable record 的 WAL 前比对。将 retryable storage error 保留为明确 Backpressure，HTTP 返回 503、稳定错误码、retryable=true，而非将容量不足标成 corruption。
5. cancellation/并发/错误归属/配额枯竭差分测试→真实 WAL 与 HTTP 容量拒绝→publish 分项成本→全量本地验证→原生 x86-64/ARM64 与双向备份。

## 状态转换与锁序

`Idle → Preparing（maintenance mutex）→ Prepared（owned permit + candidate）→ WAL durable → Installed → Idle`。
Preparing 错误和未提交 Prepared Drop 都回到 Idle；Drop 无业务提交。WAL durable 后进程崩溃仍由现有 WAL 重放，不持久化内存凭证。

prepare 在 maintenance mutex 下确认无 pending，获取 owned permit，捕获当前 head、Manifest generation、delta root。构造 `head+1` 的完整候选，所有新行/entry/路径沿用同一 retained pool。成功返回时释放 mutex，但保留 permit，避免维护把候选所依赖的 delta prefix flush 后再次安装而形成重复 key。候选不暴露给普通读者，也不能通过 mutation getter 修改。

候选因 hard limit 失败时允许在 WAL 前对已有 committed prefix 执行一次现有 bounded compaction/freeze 并重试；失败候选必须先 Drop，不能因自己的临时 root 导致预算无法释放。旧 snapshot pin 仍计费，空间不足则拒绝 prepare；maintenance 可能推进 durable watermark/Manifest generation，但新业务 head 始终不变。不可通过扩容或更换 pool 绕过预算。

publish 消费 owned token，在 maintenance mutex 下核对具体 provider 类型、permit 所属数据库、预备序号、当前 head、Manifest generation 与 receipt。拒绝伪造、跨数据库、重复/乱序或非 durable receipt；错误归属不能释放目标数据库另一个有效 token。正确路径只安装候选 root、更新 head、释放 permit；随后可按现有策略尝试 soft-threshold 文件维护，失败记录 debt，不使已发布候选回滚。读者只会看到 old 或 new 完整 root。

锁序保持 Engine commit mutex → storage maintenance mutex → storage State。跨 WAL 不持有 storage mutex/RwLock，snapshot 查询不需要 permit。metrics 在 maintenance mutex 下读取目录/状态，但不因 pending permit 而拒绝，暴露 pending 与 retained used/peak/limit，避免容量反压时监控也失效。内部 `_locked` 维护函数只由已经持有 mutex 的调用者执行。

owned permit 本身不提供自动超时撤销：已经到达 durable WAL 的调用者可能只是调度延迟，后台强行取消会破坏可发布性。调用者必须消费或 Drop 凭证；永久泄漏凭证属于库调用者资源泄漏，表现为可观测 busy，不能静默绕过。进程退出后 permit 不影响重开。

## 预算与性能边界

Prepared 只保留候选树、不可变元数据和 permit，不额外保留完整 MutationBatch。候选节点/行的 reservation 与最终安装对象为同一份，不在 publish 先释放再重新申请；其他读者和写入不能偷用已保留额度。输入请求、WAL 序列化、Engine/索引、encoder 缓冲和 allocator RSS 尚不属于完整全进程 governor，本轮不得将 delta admission 作为进程级 OOM 保证。

删除 publish 的重复批次校验/行转换/树 apply；必要的校验与候选构造只发生在 prepare。允许以一个明确有界临时行数组适配已有 delta API，后续借用 row view/owned batch 的分配优化需单独 oracle 与测量，不在本轮扩大 unsafe 或改变格式。比较 1k/10k 活跃 delta 下的 prepare 与 publish 分项、至少 30 样本和完整可见性对拍；publish 计时必须说明是否触发自动文件维护。CPU 快路不冒充 HDD/WAL 端到端性能。

## 验收硬门禁

- 通用 permit：只能有一个 owner、跨线程传递/归属验证、Drop 后可重取、并发 CAS。
- storage：pending 候选对新旧 snapshot 都不可见；metrics 可用；竞争 prepare/所有维护入口 fail-fast；Drop 恢复额度和可写性；跨库/伪造/错误序号/receipt 失败不发布。准备成功后用测试占满余下预算，publish 仍成功且 retained peak 不增加，证明没有二次 admission。
- 自动维护：soft freeze、hard-limit 下 WAL 前 freeze/retry、磁盘/目录 admission 失败、历史增补与备份 lease、reopen、空事务、任意 target checkpoint 均保持已有契约。
- Engine：retained 不足时 WAL byte/head、storage/Engine head、对象、幂等状态均不变且 readiness 保持成功；释放 pinned reader 后相同幂等键可首次成功提交；WAL 前异常 Drop 不泄漏 slot；WAL durable 后重放仍恢复投影；所有提交族复用统一边界。
- HTTP：低 retained 配置启动真实服务，请求得到 503/稳定 retryable code、readiness 仍成功、head 不增长；以合理容量重开后同一 key 成功。Raw 与 adaptive、原生两架构均执行，不只测试 Error 枚举映射。
- 3000 行、依赖/正式文档边界、fmt/clippy/full tests、E2E、audit、双向 backup 全部为硬门禁；需求矩阵和运维文档同步新旧契约及仍未完成范围。

## 验证证据与剩余范围

新增通用 permit、storage 候选生命周期、六类 Engine 提交入口及真实 HTTP 反压测试。低预算测试先在旧实现复现 WAL 已追加后才失败的问题，再验证修复后 WAL 文件逐字节不变、head/幂等不变、ready 正常；长期 reader 释放后同一 key 可提交，WAL 锁异常也不泄漏候选。实际占满剩余 pool 后仍能发布且使用同一 payload 地址，证明不是瞬时 free-byte 检查。

[prepared-publication 原始报告](../performance-reports/2026-09-09-prepared-publication.json) 保存 1k/10k × 128 B/4 KiB、每项 30 样本的 prepare/publish/cancel 分项和可见性 oracle。仅测 CPU、无 WAL/fsync/自动文件维护，不构成 HDD 吞吐或 ARM64 性能认证；也不表示 ADR-0046 的 AVL 写入分配成本已解决。全进程、WAL 空间和同步索引最坏容量的真实预留仍需后续独立设计。
