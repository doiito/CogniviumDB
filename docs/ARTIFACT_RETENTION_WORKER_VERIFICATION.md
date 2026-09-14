# Artifact Retention 原子 worker 验证记录

- 日期：2026-09-14
- 设计：ADR-0134、ADR-0152～0158
- 状态：核心事务、active runtime worker、Deletion Intent、HTTP/SDK/C ABI 管理面已实现；六个物理域 proof 与物理 HDD/原生 ARM64 发布认证未完成

## 已验证范围

实现使用固定 durable head 上的已验证 active Retention provider 选择候选和依赖；provider unavailable、
opening、fenced 或 watermark 滞后时失败关闭，不回退扫描 Engine State。每个候选在 commit guard 内由
Storage authority 再次核验 Artifact version/system interval/policy/hold、Chunk 父关系、Claim 状态和
Evidence 对历史 Artifact 的精确 version/URI/digest 绑定。

`ApplyArtifactRetention` 用一帧 WAL、一个 Storage MutationBatch 和一个 commit sequence 同时提交 Artifact
tombstone、全部 Chunk tombstone、Claim Expired 新版本与versioned Deletion Intent。State replay 在首次 mutation 前完成 canonical
顺序、依赖关系、open history 和 statistics clone 预演。Storage projection 也先在私有 mutation vector 中
验证全部 predecessor，再整体追加。

索引同步已拆到 `engine/indexes/sync.rs`：同一 sequence 的所有 current Resource、Claim、Memory delta 分域
稳定排序，并对每个 provider 只调用一次完整 batch。Retention delta 同时处理本事务的全部 old/new
projection；超过 generation 单提交 mutation 上限或 64 MiB operation/WAL 恢复边界的候选在持久化前记为
dependency-limit skip。

管理接口为 `POST /v1/resources/maintenance/reap-retained`，要求独立 `resource.manage`；writer 不隐含该
权限，operator、owner或显式 allow 可调用。请求/响应、OpenAPI、Rust/Go/Java helper、共享 golden contract、
Deletion Ledger精确读接口及当时的 C ABI v1.4 operation 16/17 已同步；后续双人hold治理由v1.5 operation 18/19兼容追加。指标只输出低基数总量、最后 cutoff/commit 和既有 runtime generation
信息。

## 执行证据

以下门禁在 `/dev-data/ai-test/project_report/td_agent/CogniviumDB` 执行：

~~~text
cargo test --workspace --all-targets --all-features
结果：通过；主库 203 passed、2 ignored，workspace 其余 suite 全通过；需要专用持久介质的性能型用例未冒充执行结果。

cargo test -p cogniviumdb --lib \
  engine::retention_runtime::tests::persistent_artifact_is_scrubbed_caught_up_installed_and_reused_without_second_open
结果：通过。
~~~

持久 E2E 真实构建并发布八文件 Retention generation，full-artifact scrub 后激活并追平；随后一个事务关闭
1 个 Artifact、1 个 live Chunk，将 1 个 current Verified Claim 转为 Expired。测试证明：

- current Artifact/Chunk 不可见，旧 snapshot 仍读到原 Artifact；
- current Claim 集合移除 Expired Claim；
- active provider 从 schedule 删除已处理 Artifact，但保留未到期候选；
- runtime watermark 与 durable head 同步到事务 sequence；
- 关闭并重开 Database 后上述 authority 与 provider 结果一致；
- forged Evidence preflight 测试在任何 State/statistics/history 修改前失败；
- Deletion target digest按Artifact/Chunk/Claim流式生成，乱序、重复、跨tenant及伪造record在mutation前失败；
- revision 1仅确认logical_visibility，其余六域保持pending且`complete=false`，精确点查跨重启保持同一ID和摘要；
- 内部durable revision operation在固定Storage head精确读取previous，以expected revision/commit做CAS并复用
  共通successor内核；测试provider生成的revision 2通过真实WAL、重启和备份恢复且不能回退或替换旧proof；
- 可扩展proof registry按domain/provider ID路由可信进程内实现，核验proof kind、固定authority head、Deletion
  ID、target digest、deadline及候选/logical bytes/backend calls硬上限；只有字段私有的verified token可进入
  Engine reconcile，未知provider在WAL前失败且ledger不变；physical I/O unknown与measured zero分开记录；
- 新Deletion Intent在同一Storage batch写入六个有序physical-domain pending schedule行；单域ack同批删除对应
  行并把其余五行的expected revision/commit推进到新head。E2E验证6→5、Cache任务消失、其余revision=2，
  并在重启与完整备份恢复后逐项一致；Storage已提供Columnar/Delta lower-bound合并和有界半开范围分页，
  schedule selector已按domain/due固定head分页并逐项交叉验证Ledger；自动worker尚未接入，当前不运行全类型扫描替代品；
- Catalog引用的Retention不可变制品进入同一一致备份；新目录恢复后runtime保持Active、due集合一致，Deletion
  ID/digest/commit/obligations逐字段相同，Artifact/Chunk/Claim不会复活；
- 同 sequence 两个 Resource tombstone 的索引批次按稳定 ID 顺序完整生成。

执行目录挂载为 `/dev/sdd1` 上的 ext4，选项包含 `noatime,nodiratime`；leaf `/dev/sdd` 报告
`ROTA=1, MODEL=Virtual Disk`。它不是 tmpfs，因此可作为持久软件/恢复 E2E；由于设备是虚拟盘且本轮没有
cold-cache、P95/P99、并发干扰或进程 physical-I/O 计数，本记录不把它称为真实机械 HDD 性能认证。

## 尚未关闭的硬门禁

- Retention worker 的独立 CMR/SMR 机械盘 1/4/16 并发、cold/warm cache、fsync、P95/P99 和长稳矩阵；
- 原生 x86-64 与 ARM64 的同格式 build/open/catch-up/reap/scrub/corruption/backup/E2E；
- 针对大依赖事务的 WAL/Storage/index 每个故障点与双 worker/backup restore 扩展矩阵；
- legal-hold、authority/WAL/index/cache/snapshot lease/backup实际proof provider、pending schedule自动worker/逐操作收据与可证明物理擦除；
- backup inventory、备份到期删除确认和restore-before-read deletion manifest仍未实现，不能把“备份携带ledger”
  误报成`backups`域已确认；
- SIMD CRC、压缩、io_uring、Direct I/O 仍按共通 capability dispatch 和目标 HDD 实测收益决定，不因可用
  就默认启用。
