# 运维手册

## 启动与停止

Retention数据库级目录观察须独立`retention.read`能力和system scope；普通
业务凭据不继承此权力。分页失效409需显式重新开始，不能无限重试同游标。
health只是固定元数据观察，不会做恢复/追平/scrub，也不是磁盘健康证书。
读取池达到上限时返回503，body仍在途会继续持有费用，不能通过清零逻辑
计数释放实际owner。权限、限额和调用方法见[公共读取](RETENTION_PUBLIC_READ.md)。

可选离线稀疏推理的服务、维护和长稳配置共用`--learned-sparse-config` / `COGNIVIUM_LEARNED_SPARSE_CONFIG`。
部署前阅读[离线运行时配置](LEARNED_SPARSE_RUNTIME_CONFIGURATION.md)，必须替换示例占位摘要并保持计划身份一致；
配置入口与真实模型/完整生产验收分开记录。

生产使用专用系统用户和仅该用户可读写的数据目录。服务收到 SIGTERM 后停止接收请求；每笔已确认事务此前已独立同步，无需依赖优雅退出保证耐久性。API key 不写入仓库；生产优先由编排平台把完整配置发布到私有文件，环境/命令行字符串只保留兼容用途。

`--api-keys-file`/`COGNIVIUM_API_KEYS_FILE`、`--api-keys`/`COGNIVIUM_API_KEYS`和`--signed-token-trust-file`/`COGNIVIUM_SIGNED_TOKEN_TRUST_FILE`严格三选一。文件路径必须是绝对UTF-8路径，目标必须是非符号链接普通文件，权限精确为`0400`或`0600`；读取使用no-follow打开并在前后复核device/inode/size/mtime/ctime。静态key原始文件最大8 MiB，保持单行无控制字符合同；签名trust原始JSON最大1 MiB，允许JSON规定的TAB/CR/LF，严格拒绝重复成员、未知配置、私钥和不支持的算法。初始文件在开库和监听前完整验证，失败直接停止启动。字符串入口不会热更新，并可能暴露给宿主进程参数/环境诊断，因此不作为首选生产来源。

legacy `key=tenant` 记录为升级兼容 owner，启动日志会报告 `legacy_owner_entries`；最小权限部署使用 `key=tenant|subject=...|roles=...` 扩展记录。角色集合、`allow`、`deny`、`purposes`、`workspaces`、`resources` 用 `+` 分隔，记录仍用逗号分隔；保留分隔符不能出现在扩展值中。所有记录必须使用相同非零 `policy_generation`。未知/重复字段、重复凭证、空能力、无效时间窗和已过期配置都会在开库前拒绝。token 仅以 BLAKE3 摘要保留；配置原文、Authorization header、摘要和完整私有文件路径不进入日志。

文件来源默认每1000毫秒轮询，可用`--authorization-reload-interval-ms` / `COGNIVIUM_AUTHORIZATION_RELOAD_INTERVAL_MS`在250～300000毫秒内调整。原`--api-keys-reload-interval-ms` / `COGNIVIUM_API_KEYS_RELOAD_INTERVAL_MS`继续作为兼容入口，但新旧选项不能同时设置。发布者必须在同目录创建`0600`临时文件，完整写入并同步，原子rename到固定路径，再同步父目录；不要原地截断写。新配置的非零`policy_generation`必须严格大于活动代次。内容未变可恢复可用状态而不伪造代次；新内容同代、回退代、缺失、链接、权限错误、超限、非法UTF-8/控制字符、读取竞态或解析失败都会故障关闭，不会继续向新请求供应最后良好provider。修复为最后良好字节或更高代完整配置后自动恢复。

签名trust采用[ADR-0507](adr/0507-short-lived-signed-capability-tokens.md)的`cognivium.authorization-trust.v1` envelope：每个issuer显式配置audiences、algorithms、最大生命周期/时钟偏差、capability ceiling、workspace/purpose要求与JWKS。只给daemon公钥，不给签发私钥。平滑换钥先以更高代保留新旧key，再以下一代删除旧key；紧急撤销通过提高`minimum_issued_at`并发布更高代完成。`signatureVerifications`、`signatureCacheHits`和`signatureVerificationOverloads`跨发布代次累计；相同内容恢复保留缓存，新的provider使用新缓存。此接线已有daemon模块测试；HTTP/各语言SDK的16 KiB主/审批token合同、签名双审批、生产E2E和算法性能验收尚待完成，部署就绪状态见[跟踪矩阵](REQUIREMENTS_TRACEABILITY.md)。

声明 purpose/workspace 约束的请求必须分别携带 `X-Cognivium-Purpose`/`X-Cognivium-Workspace`。业务端点在 body 提取前检查细粒度 action；401 带 `WWW-Authenticate: Bearer`，401/403 和授权provider不可用的503均带 `Cache-Control: no-store`。`/metrics` 需要 `metrics.read`，其 `authorization` 子对象除 attempts/authenticated/authorized/unauthorized/forbidden/expired/constraintDenied 外，还提供 unavailable、configurationGeneration、configurationReloadSuccesses、configurationReloadFailures和configurationAvailable。provider不可用时业务请求返回可重试503 `AUTHORIZATION_PROVIDER_UNAVAILABLE`，`/health/ready`返回503，`/health/live`保持200。当前provider不代替TLS/mTLS、OIDC/短期签名token、对象/关系级ABAC、静态加密/KMS或外部不可变审计；这些边界仍按[ADR-0085](adr/0085-extensible-request-authorization-boundary.md)和[ADR-0506](adr/0506-reloadable-authorization-snapshot-source.md)保持开放。

`POST /v1/memories/search` 在读取 body 前要求 `memory.read`。current durable head 上可组合 `memory-fulltext` 与 `memory-temporal` 的 text/agent/kind/event-time 候选；历史 snapshot 必须从 Memory system interval 权威扫描。无论访问路径如何，tenant、删除、TTL 与全部 predicate 都重新复核。`max_candidates` 同时约束 Provider 候选总量和 authority scan，`deadline_ms` 覆盖完整请求；超限或超时不返回部分结果。任一 stale watermark、domain/capability 不匹配、Provider 错误或可能截断都会丢弃整个索引计划并从 authority 起点重做，trace 的 `fallback_reason` 用于诊断，不能作为业务分支条件。

监控 `memory_fulltext_index_generation/delta_seq`、`memory_temporal_index_generation/delta_seq` 以及 `memory_searches_total`、`memory_index_plans_total`、`memory_index_fallbacks_total`、`memory_index_candidates_total`、`memory_authority_examined_total`、`memory_authority_matched_total`、`memory_expired_filtered_total`、`memory_deadline_rejections_total`、`memory_budget_rejections_total`。两个 watermark 应与 durable head 同步；持续 fallback 先检查 index health/rebuild queue 与 generation，不得通过关闭 authority 复核恢复吞吐。current index 是 resident CPU 路径，不能把它的 warm latency称为 HDD 读取性能；重启、制品打开/构建、checkpoint 和备份必须按介质指标另测。

`POST /v1/memories/maintenance/reap-expired`要求独立的`memory.manage`能力和显式`Idempotency-Key`。调用方应为一个逻辑批次固定key和完整请求，按返回的exclusive `next_after`使用新key继续下一页；收到空cursor后从无cursor开始新一轮，以捕获插入到旧cursor之前的对象。`max_items`范围1～1000，`deadline_ms`范围1～60000。首次调用在commit guard内冻结cutoff和候选，一个tenant请求只产生一个strict WAL提交；全部tombstone共享`commit_seq`，零候选也提交一次。WAL前超时、损坏或资源拒绝不产生提交，批次不返回部分成功。相同key和相同请求在当前进程或重启后返回原`batch_id`、摘要、序位、计数和cursor并标记`idempotent_replay=true`；相同key改变任一请求字段返回409。不要并发扩大worker数来绕过HDD fsync瓶颈，同一逻辑批次也不得生成新key盲重试。

监控`memory_expiration_entries`、`memory_ttl_reaper_runs_total/candidates_total/reaped_total/concurrent_skips_total/deadline_exhausted_total/failures_total`以及最后cutoff/commit sequence。runs包含幂等重放和拒绝调用，candidate/reaped只在首次成功提交时增加；空批次仍可推进最后commit sequence。expiry目录只保存current调度元数据并在恢复时由authority重建；它不等同于法规擦除、legal hold或备份删除证明。当前100k报告只认证resident选择算法，Virtual Disk上的结果不得用于估算物理HDD批提交吞吐。

`--crc32-kernel auto|portable|hardware` / `COGNIVIUM_CRC32_KERNEL` 是全局选项，适用于 serve、verify、checkpoint 和 backup。默认 auto 复用已审计依赖的运行时选择；portable 禁用可选 CRC 加速，供兼容和诊断；hardware 要求可用 capability，自检/能力失败直接拒绝启动。策略在首次存储使用前固定，运行中不可切换。服务启动输出 `crc32_policy/kernel/hardware_available/fallback_reason`；小块仍可能由所选依赖采用表算法，不能把 backend 名称解释成每条记录都执行 SIMD。库用户可在打开数据库前调用 `common::checksum::configure`，默认不配置即 auto。

三种策略写入完全相同的 IEEE CRC，切换策略或 x64/ARM64 恢复不要求格式迁移；CRC32C 不是可替换选项。Raw 页去重校验不会取消 decoded CRC 验证；压缩页仍分别校验前后字节。自检不能替代文件完整性验证、备份和故障测试。

Contradiction写入口为`POST /v1/knowledge/contradictions`和`POST /v1/knowledge/contradictions/{id}/resolutions`，必须携带`knowledge.write`与Idempotency-Key。调用方应提交两个Claim和关系版本的CAS值，不能用普通Claim transition绕过开放关系；一条Claim仍有其他开放关系时会保持Contested。按Claim读取必须沿返回的exclusive `next_after`分页，单页最多256关系、16 MiB、30秒；默认只返回Open，审计方显式设置`include_resolved=true`。越界cursor、Evidence归属错误、关系/端点身份不一致、storage head漂移或任一后部坏行都整页失败，不返回部分可信结果。当前目录查询复用32 KiB页双CRC、codec、Manifest和设备governor；不要为降低一次窄范围延迟而增加并发随机读或关闭校验。

页压缩通过不可变 `PageCodecRegistry` 注入 Columnar reader/writer；注册身份是稳定非零 `(id,version)`，扩展 ID 从 1024 开始，重复、越界、不可逆空输入或未注册 codec 均拒绝。CLI 开放 `raw`、`adaptive-zstd-level1` 和 `adaptive-lz4-fast`；后两者都是显式候选，不是默认授权。自定义算法是显式库集成能力，不能靠部署时注册使恢复包格式接受新 ID。新增算法必须给出 scratch 上限、跨架构互换和目标介质数据，未通过时不得作为默认值。

HDD 规格见 ADR-0048。32 KiB 页/1 MiB extent 是当前实现起点，不是所有 HDD 的最优值；页和连续读取粒度分别配置。未经实测不提高默认压缩等级或设备队列。性能报告必须标明物理介质/虚拟化、缓存温度及实际读写；当前开发工作盘 ROTA=1/Virtual Disk 不能作为真实机械盘认证。局部 checkpoint 已实现；全进程资源与按盘调度只完成首批接入，不按参考预算表直接声称支持 1 GiB 超内存生产库。

批量点查默认最多 4,096 个输入 ID，`max_point_batch_rows` 同时限制排序、去重、路由和结果槽；默认 `max_point_batch_materialized_bytes=268435456` 对唯一 winner 与重复展开结果做保守峰值准入。调用方应通过 `get_rows_with_options` 传递端到端 deadline；超行数、超字节、deadline、损坏或底层 I/O 错误都使整个 batch 失败且不返回部分结果。单 ID 继续使用 `get_row`。页合并只覆盖实际请求的相同/相邻页并受 extent 上限约束，不会为了减少调用跨稀疏 gap 读取。

容量规划和告警至少采集 `point_batch_requests_total`、`point_batch_input_ids_total`、`point_batch_unique_ids_total`、`point_batch_deduplicated_ids_total`、`point_batch_rejections_total`、`point_batch_result_materialized_bytes_total`，以及列式 `lazy_point_batch_calls`、`lazy_point_batch_ids`、`lazy_point_batch_groups`。rejection 上升应先检查调用 fan-out、重复展开后的 payload 峰值与 deadline，不应直接提高硬限额；group 数接近 unique ID 数通常表示请求稀疏或布局失配。持久虚拟盘 warm-cache A/B 只能用于验证软件放大，物理 HDD 上线仍须独立执行 cold/warm、设备队列和维护干扰门禁。

Manifest-bound v3 Base/Run inner 在普通重开时只验证路由 metadata 与 payload page 声明，状态为 `deferred_payload`；不读取的冷页损坏可能到命中或完整校验时才暴露。`/metrics` 的 `storage_segment_full_opens/deferred_opens/full_verifications/full_verification_failures`、`storage_deferred_open_payload_pages/bytes`、`storage_deferred_open_coalesced_groups/legacy_groups/metadata_bytes` 必须纳入启动、旧格式迁移和scrub观察。minor-1新文件使用CRC绑定的连续metadata prefix；legacy group长期不下降说明仍有旧Base/Run等待正常checkpoint/compaction迁移，不应为清零指标强制全库重写。管理`cogniviumd verify`会在WAL同步后完整读取并校验当前活动Base/Run，再验证恢复流；它可能产生顺序读负载，应在维护窗口或受设备governor控制执行。`verify-backup`仍对备份文件逐字节重算BLAKE3。不得把deferred启动成功当作全库bit-rot scrub成功，也不得手工修改Manifest digest/CRC。

## 全局资源与设备 I/O 准入

设备`default_wait_millis`从准入调用开始形成绝对期限；空队列也可过期，
不能把它解释为文件系统服务时间SLA。ADR-0427补齐各class的`timed_out_total`：
包括未入队拒绝和已保留容量但permit迟到取消。后一种同时计`cancelled_total`，
二者不能相加统计请求数；操作observer拒绝仍保留独立`IO_OPERATION_*`语义。
超时不授权延长期限或跳过准入，定位时结合queue、wait/service和实际调度，
见[计量验证](ADMISSION_TIMEOUT_ACCOUNTING_VERIFICATION.md)。

`--process-retained-memory-bytes` / `COGNIVIUM_PROCESS_RETAINED_MEMORY_BYTES` 默认 4 GiB。storage memtable 的 `--memtable-retained-bytes`、`--page-codec-session-memory-bytes` / `COGNIVIUM_PAGE_CODEC_SESSION_MEMORY_BYTES`（默认 512 MiB）、row-group/filter cache、transient full-group decode、文件 source buffer、lazy metadata/decoded extent/page scratch、writer buffered/encode scratch，以及 Provider 解码/构建/增量变更内存都派生自该父池。启用 adaptive Columnar 或 recovery-pack 压缩时，启动会在创建数据库目录前验证 codec session 上界；cache/source、一个由 `max_decoded_row_group_bytes` 推导的 writer 最坏工作集和索引子池与父池不相容也会预先失败。运行中读额度不足返回可重试 `COLUMNAR_READ_MEMORY`，写额度不足返回可重试 `COLUMNAR_ENCODE_MEMORY`；不在持久写入途中关闭 CRC、跳过列或回退压缩策略。`page_codec_memory.sessions`、row-group resident/transient、filter cache、`source_buffer_memory`、`lazy_extent_memory`、`lazy_decode_memory`、`encode_buffered_memory`、`encode_scratch_memory` 的 used/peak/limit/rejections 与父级 `retained_memory` 同时公开。该计量是 allocation ownership estimate，不是 RSS/cgroup memory；Engine State、调用方最终行/payload/响应缓冲和部分 eager 中间列仍须单列规划。

Engine查询结果和`POST /v1/query`连续JSON响应分别使用`--query-result-memory-bytes` / `COGNIVIUM_QUERY_RESULT_MEMORY_BYTES`与`--query-wire-memory-bytes` / `COGNIVIUM_QUERY_WIRE_MEMORY_BYTES`，默认各256 MiB；两者是同一process父池下的独立child，不是可相加的进程容量。wire编码先无输出精确计数，再按`2 × encoded bytes + 256 B`取得额度，才分配固定buffer并编码；不足返回可重试503/`QUERY_WIRE_MEMORY`，不返回部分body。监控`query_wire_memory.{used,peak,limit}`、admissions/rejections、encoded responses/bytes及allocation/serialization/contract failures；网络body或测试收集的最后`Bytes`仍存活时used必须非零，最后owner释放后应回到并发基线。contract failure表示容量或两遍确定性合同失效，应停止发布并调查平台allocator/serializer，不可通过关闭准入绕过。该域不覆盖其他endpoint、socket/TLS内核或库buffer、客户端复制及查询中间集合，详见[查询 Wire 内存验证](QUERY_WIRE_MEMORY_VERIFICATION.md)。

Memory显式巩固使用`--memory-consolidation-memory-bytes` /
`COGNIVIUM_MEMORY_CONSOLIDATION_MEMORY_BYTES`独立子池，默认512 MiB。内核先在固定source ordinal上完成无大集合扫描，
取得scratch额度后才构造feedback引用和借用ID去重表，再按唯一proof输出、提交期副本及最大合法WAL buffer增长同一
reservation；不足返回可重试503/`MEMORY_CONSOLIDATION_MEMORY`，Storage、WAL、audit、Outbox和幂等目录均不变化。
完整DurableRecord还会在authority prepare前执行无缓冲精确JSON计数，超过64 MiB WAL payload按输入过大拒绝。
监控`memory_consolidation_memory.{used,peak,limit}`、`memory_consolidation_replay_memory.{used,peak,limit}`及各自
`*_admissions_total`、`*_rejections_total`、
`*_last_required_bytes`、`*_maximum_required_bytes`；静止`used`必须为零。该额度是操作所有权上界，不包含请求body、
已持久Engine State、allocator元数据、OS page cache或全进程RSS，详见[ADR-0331](adr/0331-governed-memory-consolidation-plan.md)。
最大64×256完整耐久管线的当前回归门禁为commit wall P95不超过1秒、warm/mixed完整重开P95不超过5秒；两者必须
分别报告，不能把component计划时间或页缓存命中替代。当前持久Virtual Disk基线与复现方式见
[ADR-0334](adr/0334-memory-consolidation-durable-pipeline-gate.md)；物理HDD发布认证仍要求独占介质上的cold/warm与干扰矩阵。

`POST /v1/query/pages`缺省使用`materialized`，一次执行并在`query-result-memory`父池保留最终有序结果；首请求可显式选择`streaming`，让无relationship、聚合、显式排序或EXPLAIN的单一Claim/Resource查询固定逻辑身份目录根与authority快照，按业务逻辑ID顺序逐页执行，或者使用`auto`在任何源读取前安全选择。流式会话跨页累计SKIP/LIMIT、`max_scan_rows`和绝对deadline；未完成页的`total_rows`为null，必须以`complete`终止。续页不得再次发送execution。逻辑目录使用独立`--ordered-identity-memory-bytes` / `COGNIVIUM_ORDERED_IDENTITY_MEMORY_BYTES`硬上限，默认256 MiB；`--ordered-identity-provider` / `COGNIVIUM_ORDERED_IDENTITY_PROVIDER`以完整`id@version`选择注册实现，缺省为`builtin.ordered.persistent-avl@1`。未知、零版本或部署未注册的key在创建数据目录前拒绝；切换实现会在每次启动从authority重建，不构成持久格式迁移。不足或目录水位落后时，显式streaming以可重试`ORDERED_IDENTITY_STALE`失败，auto在任何候选读取前回退materialized，不能关闭authority复核。目录是advisory index：在线可重试同步失败不改变数据库readiness且不阻断其他索引，已签发会话继续使用故障前固定root；低预算启动通过所选同一Provider安装空目录而不阻止开库，提高预算后重启会从authority重建。可用`--query-page-maximum-sessions`、`--query-page-maximum-rows`、`--query-page-session-ttl-millis`和`--query-page-maximum-token-bytes`（对应`COGNIVIUM_QUERY_PAGE_*`环境变量）设置会话数、单页行数、TTL和token输入上限；默认分别为128、256、30秒和64 bytes。容量耗尽返回可重试503/`QUERY_PAGE_CAPACITY`；未知、过期、跨tenant或重启前token返回409/`QUERY_PAGE_EXPIRED`。除active/issued/replayed/expired/capacity指标外，应监控materialized/streaming session/page、auto fallback、streaming rejection以及`ordered_identity_provider_{id,version}`、`ordered_identity_{watermark,entries,memory}`、`ordered_identity_available`、`ordered_identity_sync_failures_total`和`ordered_identity_startup_degradations_total`。运行指标中的Provider身份来自已安装目录而非原始配置；身份或水位合同漂移会使写路径readiness失败关闭。available为false或目录水位落后时，普通查询与写入仍可服务，但应排查目录额度并规划带足额预算的滚动重启；不得跳过水位缺口、删除authority数据或关闭复核。详见[ADR-0272](adr/0272-bounded-query-page-capability.md)、[ADR-0274](adr/0274-logical-order-streaming-query-pages.md)、[ADR-0275](adr/0275-advisory-ordered-index-degradation.md)与[ADR-0276](adr/0276-pluggable-ordered-identity-provider-registry.md)。

WAL 恢复使用 `--wal-recovery-memory-bytes` / `COGNIVIUM_WAL_RECOVERY_MEMORY_BYTES`，默认 134217728 bytes、最大 1 GiB，必须非零且能被进程 retained-memory 父池容纳；不相容配置在数据库目录创建前失败。每段 64 KiB reader buffer 与每个原始 frame payload 在分配/读取前准入，compatibility collection 的 reservation 保留到 frame 被消费或 drop；额度不足返回可重试 `MEMORY_BUDGET_EXCEEDED`，allocator 拒绝返回可重试 `MEMORY_ALLOCATION_FAILED`，不得通过关闭 CRC、截断或删除 WAL 重试。`wal.recovery_memory.memory.used/peak/limit`、reader/frame admissions、delivered、rejections、allocation failures 与最大 frame request 用于判断守恒；静止 used 应为零。该额度不覆盖解码后的完整 `Vec<DurableRecord>`、Engine State、恢复证明表或 cgroup/RSS，具体证据和未完成项见 [WAL 恢复内存验证](WAL_RECOVERY_MEMORY_VERIFICATION.md)。

索引原始制品加载使用 `--index-artifact-load-memory-bytes` / `COGNIVIUM_INDEX_ARTIFACT_LOAD_MEMORY_BYTES`，默认 1 GiB+8 MiB，必须非零且不超过进程父池；不相容配置在创建数据目录前失败。`index_artifact_load_memory` 报告 used/peak/limit，`index_artifact_manifest_memory_admissions_total`、`index_artifact_snapshot_memory_admissions_total` 和 `index_artifact_load_memory_rejections` 报告成功准入与拒绝。`ARTIFACT_MEMORY` 是可重试 503：在线构建可在释放竞争 owner 或提高配置后以同一幂等键重试；启动打开 Catalog active generation 时必须停止启动并保留 `index-artifacts/generations`，禁止手工移动或删除该健康制品。此预算只覆盖 Manifest 工作集与 `ArtifactSnapshot` 原始 bytes；Provider 解码后的全文、向量、图与标量常驻内存由下述独立子池计费，不得把两者合并或重复计费。

Provider 索引使用 `--index-provider-memory-bytes` / `COGNIVIUM_INDEX_PROVIDER_MEMORY_BYTES`，默认 2 GiB，必须非零且不超过进程父池。`index_provider_memory` 报告 used/peak/limit，`index_provider_build_memory_admissions_total`、`index_provider_open_memory_admissions_total`、`index_provider_apply_memory_admissions_total`、`index_provider_memory_rejections` 和 `index_provider_memory_contract_violations` 分别报告准入、拒绝与算法低报。`INDEX_MEMORY` 是可重试 503：启动打开失败必须保留健康 active artifact；在线 build 在发布前失败不写制品或 Catalog，发布后 reopen 失败只按未引用孤儿流程处理；apply 准入失败不调用 Provider，索引结构和水位不变。合同违规不得通过扩大配额绕过，应隔离该 Provider 并调查 estimator/decoder。

HDD 分页精确向量查询使用独立的 `--paged-vector-query-memory-bytes` / `COGNIVIUM_PAGED_VECTOR_QUERY_MEMORY_BYTES`，分页全文使用`--paged-fulltext-query-memory-bytes` / `COGNIVIUM_PAGED_FULLTEXT_QUERY_MEMORY_BYTES`；两者默认各256 MiB，必须非零且不超过进程父池。`paged_vector_query_memory`和`paged_fulltext_query_memory`分别报告used/peak/limit及admissions/rejections。查询在读取目录叶或数据页前完成最坏查询工作集准入；`INDEX_QUERY_MEMORY`为可重试503，不应通过关闭页校验或放大单页绕过。生产建索引时可将`claim-vector`设为`builtin.vector.paged-exact`，或把`claim-fulltext`/`memory-fulltext`显式设为`builtin.bm25.paged`；配置页面、目录叶和compression后，必须依据真实块设备的cold/warm p95/p99、物理读取字节与压缩率裁决。每个artifact打开时验证强摘要，查询时仍验证页头、编码内容和解码内容CRC；任何分页格式损坏都应触发generation隔离与重建，禁止原位修补。

流式索引 artifact 的默认单文件/单 generation 上限分别为 1 TiB/2 TiB，可用 `--index-artifact-max-file-bytes`、`--index-artifact-max-generation-bytes`（或同名 `COGNIVIUM_...` 环境变量）下调。两个值必须非零且单文件不得大于 generation；配置在创建数据库目录前校验。上限是拒绝服务边界，不是内存预分配或容量预留：分页 Provider 通过 store-owned governed writer 顺序生产，Provider 不接触最终路径，store 在写入时计数并计算 BLAKE3，逐文件同步后再原子发布 manifest。旧的 eager Provider 仍受独立 artifact-load 内存池约束，不能因为磁盘上限较大而绕过内存准入。

External索引构建在创建staging和消费source前，经设备governor只做一次目标文件系统可用空间观测，并保守预留`计划最大scratch + 计划最大final + 4 MiB Manifest上界`。`--index-artifact-emergency-reserve-bytes` / `COGNIVIUM_INDEX_ARTIFACT_EMERGENCY_RESERVE_BYTES`设置仍须空闲的紧急余量，默认1 GiB；它是绝对字节而不是百分比。相同`DatabaseRuntime`与device identity上的并发外部任务共享预留总额，permit持有到发布或失败清理结束。空间不足在任何generation可见性前返回可重试`DEVICE_CAPACITY`；应先释放/清理同设备任务、检查异常staging与实际文件系统余量，再按恢复容量目标调整配置，禁止通过关闭CRC、同步或Manifest验证绕过。

每次WAL append也在第一字节写入前进入同一device identity账本。normal请求为完整序列化`DurableRecord`的header+payload+marker；rotation另加`max_manifest_bytes`和64 KiB元数据envelope。payload已包含audit、幂等结果和Outbox，不另按平均事件大小估算。`--wal-capacity-emergency-reserve-bytes` / `COGNIVIUM_WAL_CAPACITY_EMERGENCY_RESERVE_BYTES`默认1 GiB且不能为0。容量不足返回可重试`DEVICE_CAPACITY`且不fence WAL；真实写入/sync失败仍进入`WAL_RECOVERY_REQUIRED`。紧急余量不可用来容纳常规摄取，也不能通过调成极小值代替回收、checkpoint和容量扩展。

本地备份在创建目标根前也进入目标device identity的同一账本。计划把每个source长度按目标`f_frsize`上取整，加上精确预编码Manifest的上取整长度，以及source文件、创建目录、根和Manifest每项64 KiB的namespace包络。`--backup-capacity-emergency-reserve-bytes` / `COGNIVIUM_BACKUP_CAPACITY_EMERGENCY_RESERVE_BYTES`默认1 GiB且不能为0。permit覆盖copy、逐文件sync、readback、恢复验证、Manifest发布及父目录最终sync；失败的部分目标不凭估算抵扣permit，下一次操作重新读取真实`f_bavail`。容量不足返回可重试`DEVICE_CAPACITY`且不创建目标根；目标已存在仍优先返回冲突。跨设备备份只竞争目标账本，同设备备份会与WAL和External任务竞争。

Storage的freeze、compaction、global/history/range checkpoint和导入触发的自动freeze也进入数据库device identity账本。一次操作先持有`round_up(max_manifest_bytes, f_frsize) + 64 KiB`的Manifest guard；每个Base/Run在创建staged name前重新读取`f_bavail`，再按文件角色的完整编码硬上限持有`round_up(maximum_file_bytes, f_frsize) + 2 × 64 KiB`到内容/目录同步、no-replace发布、重开校验和Manifest binding完成，其中Base使用`max_base_segment_bytes`而不是更宽的通用Columnar上限。`--storage-capacity-emergency-reserve-bytes` / `COGNIVIUM_STORAGE_CAPACITY_EMERGENCY_RESERVE_BYTES`默认1 GiB且不能为0。容量拒绝发生在本项namespace mutation前并可重试；错误消息同时报告available/requested/already-reserved/emergency字节用于定位角色计划或并发owner，稳定错误码仍为`DEVICE_CAPACITY`。WAL已耐久后的自动freeze失败保留提交，监控`last_error_code=DEVICE_CAPACITY`并在释放空间或竞争任务后显式flush/checkpoint。不要通过降低紧急余量、跳过CRC/sync或手工删除staged/final文件绕过。

`/metrics`中的`resource_governor.device_io.capacity`以及`device_io_registry.devices[].io.capacity`报告`reserved_bytes`、`peak_reserved_bytes`、`admissions`、`rejections`、`observations`、`last_available_bytes`、`last_required_bytes`和`last_emergency_reserve_bytes`。静止后`reserved_bytes`必须为零；非零表示任务仍在运行或发生了所有权缺陷。当前账本覆盖三类索引generation发布、External workspace、新WAL/Outbox提交、备份目标及Storage维护/导入输出。旧pinned generation的已物化字节已经由文件系统`f_bavail`扣除，不重复建立长期reservation；新generation增长在发布前准入。`wal.capacity`另报告WAL admissions/rejections、rotation admissions及最后/最大请求字节；Storage另报告`storage_output_capacity_manifest_admissions_total`、`storage_output_capacity_file_admissions_total`、`storage_output_capacity_rejections_total`及最后/最大file请求；索引另报告buffered/streaming/external admissions、rejections及最后/最大请求。只有共享device snapshot维护reserved真值。备份没有第二套孤立capacity指标，应按目标device registry条目观测。生产容量告警仍须把其他未纳管输出另加到`required_free`，不能用当前指标宣称全设备容量门禁完整。

`index_external_build`是进程内Provider-neutral累计快照：`successful_builds/rejected_builds`，成功发布的source/output records、source/final bytes、spill runs、merge passes、final files，所有成功任务中的scratch bytes/entries最大峰值，以及成功/失败耗时总量和单次最大值。Store局部usage另累计`scratch_write/open/read/remove_calls_total`、`scratch_written/read_bytes_total`和`final_write_calls_total`；scratch read包含每次打开的完整BLAKE3验证及Builder后续读取，bytes只计成功完成的逻辑读取。成功任务要求scratch全部删除、无read error且final数/字节与receipt一致，否则不进入成功指标。失败任务只增加rejected与failure elapsed，不把未发布中间量混入成功总量；并发抓取允许逐原子字段近似，静止后应与generation操作记录一致。该墙钟覆盖Runtime验证、Provider构建和Store同步发布，不覆盖随后VerifiedRange open、catch-up或Catalog提交。逻辑workspace量不等于设备物理I/O；性能判定仍须同时记录设备class计数及块设备统计。Provider内部阶段仍未接入，禁止从共享设备计数前后相减冒充单任务结果。

Base/Run positioned source 共享一个 device governor。初始 HDD profile 可通过 `--device-io-label`、`--device-io-inflight-operations`（4）、`--device-io-inflight-bytes`（4 MiB）、`--device-io-max-request-bytes`（1 MiB）、`--device-io-queued-operations`（4096）、`--device-io-wait-millis`（30000）和 `--device-io-deadline-slack-millis`（5）配置；括号内为默认值，slack允许0..=60000 ms。inflight bytes 必须至少等于 request bytes × operation slots。权重由 `--device-io-commit-weight`（8）、`--device-io-interactive-weight`（4）、`--device-io-maintenance-weight`（2）、`--device-io-bulk-weight`（1）配置，不能为零。同一class只比较各workload的FIFO队首，最早deadline加slack形成eligible窗口，窗口内按workload轮转；deadline不能跨class抢占，后继也不能越过同workload队首。

`/metrics` 的 `resource_governor.device_io` 保持报告本数据库源设备；`device_io_registry` 按 identity 报告当前 runtime 的所有源/备份目标，二者都公开`deadline_slack_millis`，并分 class 提供 queued/inflight、data/metadata admitted、completed/failed/cancelled/timeout/rejected、`deadline_promoted_total`、完成字节和累计 wait/service 微秒。promotion表示deadline窗口改变了原workload轮转候选，不代表请求最终完成。`fenced=true` 表示竞争队列锁已损坏，此后即使无竞争快路径也拒绝 admission，必须停止服务并调查。逻辑读取大于 request 上限时顺序分块；超时返回可重试错误，不回退旧数据。并发 snapshot 是逐字段近似观测，静止后各 in-flight 必须归零。实现与软件消融见[Deadline I/O调度器验证记录](DEADLINE_IO_SCHEDULER_VERIFICATION.md)；物理HDD和原生ARM64仍是开放门禁。

`Database::open` 创建单库隔离 runtime；一个进程托管多库时必须用同一个 `DatabaseRuntime` 调用 `open_with_runtime`，否则无法形成同盘全进程硬额度。默认 Unix resolver 以 `st_dev` 形成文件系统调度域，label 只用于显示和 policy 一致性；RAID/LVM/网络卷等复杂拓扑须注入 `DeviceIdentityResolver` 映射，不能把 `st_dev` 解释为物理 spindle。registry 默认最多 64 个 identity，可在 runtime 构造时收紧/放宽到硬上限 4,096；同 identity policy 不一致会在 FORMAT/WAL 前拒绝。备份根据已存在输出父目录自动共享同设备额度或分离目标额度，目标校验归目标域。

数据根创建、稳定 LOCK 内容与同步、FORMAT/CURRENT 读写发布，Base/Run、storage Manifest、WAL、recovery pack、实际 backup copy/readback/发布屏障，以及 index artifact 的内容读写、同步、rename、quarantine 与 sweep 已纳管。Base/Run staging 的 create、内容读写、file sync、no-replace link、temporary unlink、directory sync 与 Manifest 的 create/write/sync/rename/directory sync 使用数据库同一 governor；启动 seal 在 orphan GC 前同步活动 Manifest 和目录。storage root/source 的 open/stat、容量/generation 及 orphan/quarantine/reclaim 目录枚举也使用同一 governor；目录 open 后每 64 entries 重新准入，总条目超过 `max_directory_entries` 时在 mutation 前失败。指标只代表已接入路径，不能替代 `/proc/self/io`、块设备和延迟观测。启动根元数据、storage seal 与 pack/WAL/artifact 扫描归入 commit-recovery，checkpoint/verify/history/range checkpoint、容量与在线回收归入 maintenance，backup copy、storage active Manifest、artifact export 与目标完整性扫描归入 bulk；异常分类漂移应视为回归。完整操作计数、A/B 和外部门禁见 [Storage 发布验证记录](STORAGE_PUBLICATION_VERIFICATION.md)与[Storage 元数据验证记录](STORAGE_METADATA_VERIFICATION.md)。

ADR-0049 新增 `storage_point_delta_hits_total`、`storage_point_run_readers_touched_total`、`storage_point_future_runs_pruned_total`、`storage_point_range_runs_pruned_total`。原 `storage_point_base_readers_touched_total` 现在仅在实际调用 Base reader 时增加，memtable/Run 短路不再计 Base 触碰。reader 触碰可命中 cache，不能当作设备 seek；实际调用/字节仍看 `storage_source_read_calls/bytes`，实际块设备读取另行采集。未命中可能仍需访问全部合格来源，不承诺常数 I/O。

ADR-0124 将 Storage 与 Index artifact 重复的 positioned-read 完整读取循环收口到共通安全内核。
`storage_source_read_calls/bytes/errors` 继续表示 source 逻辑调用；新增
`storage_source_backend_calls/backend_interrupts/backend_short_progress` 表示生产文件 source 实际
backend 尝试、中断重试和非零短进展。一个逻辑 extent 可能被 device governor 的
`max_request_bytes` 分成多个 permit，每个 permit 又可能有多个 backend call；buffered backend call
也可能只命中 page cache，不能当作 HDD seek 或块设备读取。块设备 sector/io/time 必须从绑定 leaf
device 另采。当前生产后端仍是 buffered positioned read；没有独占物理 HDD 冷热/混合负载和原生
x86-64/ARM64 门禁前，不启用 Direct I/O 或 `io_uring`。

ADR-0126 要求 calls/bytes 为零时饱和计数 helper 不进入原子 read-modify-write；非零值继续精确饱和，
不是抽样或近似。持久 warm 消融通过预设开销门禁，但这不改变上述物理 HDD 后端选择条件。

ADR-0125 的 `index_artifact_range_read` 是 LocalArtifactStore 生命周期内的 verified-range/scratch
source 总账本，包含 logical calls/bytes/errors、backend calls/interrupts/short-progress/failures。
source 或旧 generation 释放后累计不下降，进程重启从零开始。越界和 governor 拒绝只增加 logical
error；已进入 positioned backend 后的 EOF/零进展/I/O error 才增加 backend failure。该账本不含
buffered eager artifact、Manifest/目录/publish 或远端自定义 source，也不能代替 provider 页/CRC、
device governor、进程 I/O 和 leaf block 指标。

ADR-0127 的 leaf 设备采证只用于 opt-in 持久测试：从测试路径 mount 的 `MAJ:MIN` 解析分区父盘和
RAID/LVM `slaves`，再在计时区间外读取每个 leaf 的 `/sys/class/block/*/stat`。sector 按 Linux ABI
固定 512 bytes 换算，同时保留原始 sector；它不是 seek 计数。认证必须匹配显式声明设备、物理
旋转 model、独占宿主和 warm/cold 协议。缺 sysfs、Virtual Disk、共享宿主或 counter 回退必须
拒绝，不能改用 `/proc/self/io` 或 `ROTA=1` 单字段放行。

点查只校验本次答案依赖的文件页：新版本覆盖的旧文件若在打开后损坏，短路点查可能仍成功。读取该旧版本、完整 verify 和备份仍会校验并拒绝损坏；普通 Manifest-bound v3 重开只检查 metadata/page 声明，未命中 body 的 bit rot 可延迟发现。不能把点查或 deferred 重开成功当作全库健康或取消定期完整验证。FileReadView 在持久发布前绑定实际已验证文件和覆盖区间，不跳过胜出页的 CRC。

## 可选成员过滤

serve、verify、backup、checkpoint 接受 `--point-filter off|blocked-bloom-12` / `COGNIVIUM_POINT_FILTER`，默认 off。开启不主动重写旧文件；后续 flush、合并和 checkpoint 生成可选过滤列。关闭仍能读取带过滤列的文件，且仍执行完整性与权威覆盖验证；它只禁用过滤加速。库接口可通过版本化 `FilterAlgorithm`/`FilterRegistry` 扩展算法，不能更改已使用 ID/version 的语义。

`--filter-cache-bytes` / `COGNIVIUM_FILTER_CACHE_BYTES` 默认 16777216；`--filter-cache-entries` / `COGNIVIUM_FILTER_CACHE_ENTRIES` 默认 16384。0 允许禁用缓存，预算不足不会分配后再回收，而是直接读取权威 metadata。过滤缓存与 decoded row cache 分开限额，同一数据库所有活动及旧快照文件共享 pool；两项限额需要相加规划，不代表全进程内存上限。初始分区编码上限 64 KiB，构建时分区和组装输出副本最多新增 128 KiB 字节缓冲估计；不是整个 encoder 的工作集上限。

`/metrics` 的 `storage_filter` 对当前文件 reader 汇总 partitions/encoded_bytes/probes/negatives/bypasses/read_calls/read_bytes/errors；发布新 reader 后其计数重新起算，不能当成跨维护永不回退的进程 counter。`storage_filter_cache` 是共享 pool 的 entries/used_bytes/peak_bytes/limit_bytes/hits/misses/loads/load_errors/duplicate_loads/evictions/bypasses。其字节值包含在途加载和外部 pin 的保守 allocation estimate，不是 RSS；loader panic 会释放 reservation，但不计入返回错误次数。`storage_source_read_calls/bytes` 已包含实际过滤读取，不能只拿减少的 metadata 计数宣称总 I/O 收益。

过滤缓存冷 miss 可能为命中查询增加一次读取，过滤假阳性仍需查权威行。不要把这些开销从性能报告中删掉。已验证过滤分区后续发生损坏会返回 corruption；完整 verify/备份仍须定期执行。完整 row-group cache 命中优先走精确读取，不额外探测过滤器。

## 每键范围的持久增量来源预算

ADR-0051 默认 `--range-source-soft-limit 4` / `COGNIVIUM_RANGE_SOURCE_SOFT_LIMIT`、`--range-source-hard-limit 8` / `COGNIVIUM_RANGE_SOURCE_HARD_LIMIT`，要求 `1 <= soft < hard`。以每个 Run 实际完整 ID 闭区间统计同时覆盖数，包含删除及所有历史版本；互不相交的范围不共享这一计数。超过 soft 后选择时间连续且保留全历史的归并，hard 则是每个已发布/重开读视图的硬门禁。Base、唯一活跃 memtable 各另计至多一个 source；过滤页和行组可能产生多次读取，不能把 hard 当作 HDD seek 上限。

`--compaction-plan-candidates` / `COGNIVIUM_COMPACTION_PLAN_CANDIDATES` 默认 256，限制每次规划评估的窗口数。规划预算、输入 bytes/rows、文件空间、长期 pin 均可阻止维护；不会通过丢历史、跳过中间时间 coverage 或隐式全库 checkpoint 放宽上限。`/metrics` 的 `storage_range_sources` 报告 `peak/nonempty_runs/soft_limit/hard_limit` 和当前进程累计的 `coalesces/coalesce_input_bytes/coalesce_output_bytes/coalesce_elapsed_micros/plan_candidates/plan_budget_exhaustions/freeze_rejections`。这些 encoded bytes 是合并输入/输出文件量，不是设备物理写放大。

可统一配置已有的 `--freeze-rows`（65536）、`--memtable-hard-rows`（1000000）、`--max-batch-rows`（100000）、`--max-compaction-bytes`（4294967296）；环境变量依次为 `COGNIVIUM_FREEZE_ROWS`、`COGNIVIUM_MEMTABLE_HARD_ROWS`、`COGNIVIUM_MAX_BATCH_ROWS`、`COGNIVIUM_MAX_COMPACTION_BYTES`。配置统一校验，例如 hard rows 必须大于 freeze rows，差额至少容纳 max batch rows；这些是运维资源限额，不是测试专用开关。

已有库超过新 hard 时，启动在 orphan 协调前返回 `STORAGE_BACKPRESSURE`，不把它判为文件损坏。显式将 soft/hard 提高到足以打开旧视图后，先 verify 并向全新目标 backup，再离线 checkpoint，校验后恢复目标限额；serve、verify、backup、checkpoint 接收相同存储调优参数。例如诊断性 `--range-source-soft-limit 32 --range-source-hard-limit 64` 仍受全局文件数/字节限额约束，不能长期代替容量规划。收紧配置没有自动回滚旧备份的语义。

运行中不能冻结超限文件时，已确认 WAL 提交留在有界 memtable，读和 readiness 继续正常；后续写在候选内存限额处返回可重试 503，不追加 WAL、不占 head 或幂等键。释放 pin、调整合理资源限制或完成 checkpoint 后可重试同一幂等键。一次失败冻结前已经成功发布的合法归并是独立维护，不倒退其 Manifest generation。

## 健康状态

ADR-0054 的 `--wal-segment-bytes` / `COGNIVIUM_WAL_SEGMENT_BYTES` 默认 67108864、最小 1024；这是轮转目标，不是 frame 硬上限（64 MiB payload）。下一笔提交先维护上一满段，轮转失败不会撤销上一笔成功。库的 `DatabaseConfig.wal` 另约束 Manifest 默认 16 MiB、sealed 段默认 16384、目录 entries 默认 65536。达到容量上限会在新候选写入前返回可重试 `WAL_BACKPRESSURE`；本版本没有 WAL 自动 GC，不应反复重试、删除段或把扩大限额当作长期治理方案。

ADR-0055 将已有三个预算公开为 `--wal-max-manifest-bytes` / `COGNIVIUM_WAL_MAX_MANIFEST_BYTES`、`--wal-max-sealed-segments` / `COGNIVIUM_WAL_MAX_SEALED_SEGMENTS`、`--wal-max-directory-entries` / `COGNIVIUM_WAL_MAX_DIRECTORY_ENTRIES`；默认值不变，Manifest 配置硬上限 64 MiB。旧库首次新写入前需要一次新段和 Manifest 的容量，不足时可显式调整预算并受控重开，不能删除旧段绕过升级。

`/metrics.wal` 报告 `publication.recovery_required/first_failed_phase`、writer `head`、当前段、长度、sealed 数、配置、`capacity`、`namespace`、`recovery_memory`，以及 `manifest_format_version/current_frame_version/legacy_sealed_segments`。容量或恢复内存拒绝保持ready且可在释放竞争 owner/空间后重试；`WAL_RECOVERY_REQUIRED` 为非重试 503：记录可能已经完整写入，不能解释成确定回滚。停止写入，保留完整目录及残留，处理介质/容量问题后以同一目录受控重开并校验；按原幂等键确认结果。旧实例不会自动解封，隔离期间读取仅反映最后已安装业务状态；ready=false 而 live 可继续正常。若 panic 已使内部锁中毒，除无锁健康状态外不保证所有诊断或新读取仍可用。容量公式、故障边界和性能证据见[WAL设备容量验证](WAL_DEVICE_CAPACITY_VERIFICATION.md)与[WAL恢复内存验证](WAL_RECOVERY_MEMORY_VERIFICATION.md)。

WAL v2 增加独立 header CRC 和 sequence。旧库合法读取与幂等重放不切换格式，首次新提交先原子发布 v2 Manifest/current，再写业务帧。切换前先停服务并保存已验证备份；切换后上一版本应明确拒绝新 Manifest，不提供原地 writer 降级，回滚只能恢复升级前备份。旧 v1 完整头后的不完整 payload/marker 返回非重试 `WAL_LEGACY_TAIL_AMBIGUOUS`：可能是未完成追加，也可能是已提交帧长度损坏；保留取证目录，从独立已验证备份恢复，不可手工截断、改 Manifest 或删除段。当前无带独立提交边界证明的自动修复工具。详见 [WAL v2 验证](WAL_V2_VERIFICATION.md)。

数据库使用内核独占文件锁，`LOCK` 始终保留，PID 只是诊断信息，禁止以“文件存在/PID 不存在”为依据删除 LOCK。进程退出后内核释放锁。升级或回滚到旧 PID 锁协议版本必须先停止旧实例、离线校验和备份；不支持新旧锁协议二进制并发访问。已存在 FORMAT 却丢失 WAL 目录/Manifest/current 的库会拒绝启动，不会自动重建成空库；缺失 FORMAT 且 WAL 非空同样拒绝，应从已验证备份恢复，而非手工补文件。

- `/health/live` 只表示进程事件循环可响应。
- `/health/ready` 会报告 WAL 是否可写及恢复状态。
- `/metrics` 返回低基数 JSON 指标；生产环境由采集器转换或抓取。

## 备份与恢复

ADR-0057/0112 的 `--recovery-proof-budget-bytes` / `COGNIVIUM_RECOVERY_PROOF_BUDGET_BYTES` 默认 67108864，允许 64 byte..1 GiB；库对应 `DatabaseConfig.recovery.proof_budget_bytes`。启动用分页摘要表核对完整 WAL 与 checkpoint，预算不足返回 `RECOVERY_PROOF_BUDGET` 并保留既有 WAL 尾部，不是数据损坏。受控增加预算后重开；不要删 WAL 或关闭核验。表约每条 33 byte，加有界页目录/容量余量；逻辑预算限制可恢复记录数，实际目录/page allocation envelope 与复用的 8 KiB canonical buffer 则由派生自进程 retained-memory 的 `RecoveryProofMemory` child 动态计费。父池竞争返回可重试 `MEMORY_BUDGET_EXCEEDED`，allocator 拒绝返回可重试 `MEMORY_ALLOCATION_FAILED`。派生 child 无法装入父池时在创建数据库目录前失败。Engine State、解码对象、storage 缓存和调用方输出仍另计，不能据此声称完整进程内存封顶。

`/metrics.recovery` 记录本次启动的 `wal_records/checkpoint_records/proof_capacity_bytes/proof_budget_bytes/canonical_bytes_hashed/canonical_buffer_bytes` 与 proof memory charged/peak/limit/admissions，并把 `recovery_pack_records/bytes/pages/raw_pages/compressed_pages/scan_passes/recovery_anchor` 与 `retained_wal_records/wal_scan_passes` 分开。`/metrics.recovery_proof_memory` 是跨 open/checkpoint 的实时 capability 快照，公开 used/peak/limit、attempt/completion、allocation admission、rejection/failure 和最大请求；空闲时 used 必须为零。规范化摘要的 8 KiB 缓冲不混入逻辑 proof capacity，但进入父级 charge。启动以两遍大块顺序读恢复包和短 WAL 尾部、再顺序扫描 checkpoint，避免全量 payload 对照/排序与逐记录随机回表。`verify` 流式重建两部分组成的完整语义状态，同时检查实际 Manifest/head 一致，拒绝缺包、错包、序号 gap、截短或新出现的不完整尾部。详见[恢复证明内存验证](RECOVERY_PROOF_MEMORY_VERIFICATION.md)、[有界恢复设计](adr/0057-bounded-recovery-proof-and-streamed-replay.md)和[恢复包/保留设计](adr/0058-checkpoint-recovery-pack-and-wal-retention.md)。

`checkpoint` 在固定 commit sequence 生成按 ResourceID 范围排序的不可变 Base segments，逐个校验并同步后原子切换 base Manifest；随后顺序读取旧恢复根生成 `1..H` 不可变 recovery pack，完整回读，并逐记录与 storage durable_record 交叉证明，最后才原子发布 WAL Manifest v3 锚点。新 Manifest 持久后只回收不再引用的规范 pack/WAL 文件并同步目录；回收失败形成 `wal_reclaim_pending/recovery_pack_reclaim_pending` 债务而不否定逻辑 checkpoint，启动会在验证活动根以后重试。`wal_reclaimed_segments/bytes_total` 和 `recovery_pack_reclaimed_files/bytes_total` 是软件文件计数，不冒充设备 I/O。

恢复包默认 64 KiB page、Raw，文件/page/record 均有 CRC-32/ISO-HDLC，文件身份另用 BLAKE3；CRC 复用全局 `auto|portable|hardware` 内核，`auto` 只在运行架构具备受支持指令时选择硬件路径，持久结果在 x64/ARM64 相同。已用目标数据和介质验证后，可对服务或 checkpoint 显式设置 `--recovery-pack-compression adaptive-zstd-level1|adaptive-lz4-fast`（环境变量 `COGNIVIUM_RECOVERY_PACK_COMPRESSION`）；只有节省达到阈值且满足膨胀比例时才逐页采用压缩，否则保持 Raw。页、单记录、文件、记录数、目录项、最大膨胀比和最小节省分别有同名前缀的 `--recovery-pack-*` 参数及 `COGNIVIUM_RECOVERY_PACK_*` 环境变量。`--recovery-pack-capacity-emergency-reserve-bytes` / `COGNIVIUM_RECOVERY_PACK_CAPACITY_EMERGENCY_RESERVE_BYTES`默认1 GiB且不能为零；namespace与每次非零allocation增长均和WAL、Storage、索引及同盘备份共享device容量账本。不足返回可重试`DEVICE_CAPACITY`，不会发布新的WAL retention anchor；写入中途拒绝可能留下由启动reconcile回收的temporary。监控`recovery_pack_*_capacity_*`以及全局`resource_governor.device_io.capacity`，静止时reserved必须为零。不应仅凭 CPU benchmark 开启压缩、io_uring 或 Direct I/O；需在目标物理 HDD、x64/ARM64、冷热缓存与并发负载上比较 checkpoint 持锁时间及恢复 P99。

WAL 目录 inventory 使用 O(1) 条目/segment 数/最大 id fold，并每 64 项释放 Commit-Recovery 或 Maintenance metadata 调度额度；Manifest 和 segment 的路径身份、open 与长度快照在单次 admission 内完成。已有 Manifest 的 open、verify、rotation、retention 与 reconcile 使用 strict 扫描，未知名称、非 UTF-8、超长名、symlink、目录和特殊项均失败关闭。reconcile 第一遍完整验证，第二遍才删除孤儿 segment 和规范 Manifest temporary；第一遍失败时零删除。监控 `wal.namespace.inventory_*`、`verified_opens`、`reconcile_*`、`deleted_temporaries`、`admission_failures` 以及 device governor，静止时 inflight 必须为零。warm A/B 与故障证据见 [WAL 命名空间验证记录](WAL_NAMESPACE_VERIFICATION.md)；物理 HDD cold/reconcile/fsync 与当前提交原生 ARM64 未完成前不得宣称硬件认证。

恢复包目录 inventory 使用 O(1) 最大 id fold，并每 64 项释放 Maintenance/Commit-Recovery metadata 调度额度；reader 的路径身份/open/length 验证也在单次 metadata admission 内完成。reconcile 必须先完整验证全部名称、类型、数量和 active pack，第二遍才删除非活动规范文件；第一遍遇到未知或特殊项时零删除。监控 `recovery_pack_inventory_*`、`recovery_pack_reconcile_*`、`recovery_pack_verified_opens_total`、`recovery_pack_namespace_admission_failures_total` 与 device governor；静止时 inflight 必须为零。大目录 warm A/B 与故障证据见[恢复包命名空间验证记录](RECOVERY_PACK_NAMESPACE_VERIFICATION.md)，目标物理 HDD cold/reconcile/fsync 与原生 ARM64 未完成前不得宣称硬件认证。

`backup` 持有提交锁与 storage maintenance lease，固定活动 recovery pack、连续 WAL 尾部、活动 Base/Run 与未回收索引 generation。独立 provider 使用 64 KiB 缓冲复制并核对来源证明，逐文件同步及有界读回校验，再联合核对目标 pack+WAL 的 `1..H` 完整边界和 snapshot；从叶到根同步目录和输出父目录后，原子发布并同步 `BACKUP-MANIFEST.json`。这是可在线调用但阻塞新提交的全备份，不是无阻塞增量归档。

目标目录必须不存在；Unix 输出目录以 0700、数据和 Manifest 文件以 0600 创建，umask 可进一步收紧，跨用户移交需操作员显式授权。失败保留取证目录，不覆盖、不自动清理。最终 Manifest 缺失表示不完整；rename 后错误可能已经留下完整目标，但错误不是成功耐久回执。请使用新路径重试。备份父目录及源 namespace 必须由可信操作员管理，路径检查不是对恶意本机并发修改的沙箱。

恢复前先执行 `cogniviumd verify-backup --directory <不可变备份>`：有界检查 v1 清单、实际文件集合、size/BLAKE3；拒绝未知字段/版本、重复键、额外或缺失文件、链接/特殊文件和预算溢出。它不会打开数据库、创建 LOCK 或修复；唯一运行时文件例外是根 `LOCK`（至多 32 字节的数字/换行），空目录允许但计入预算。报告 `scope=file-integrity`，不代表业务语义或硬件断电认证。把通过校验的备份复制到新恢复目录后，再运行常规 `verify` 和业务恢复演练，最后切换服务；不要覆盖活动目录。常规 `verify` 会打开数据库，可能恢复/重建文件，不能替代上述原备份只读检查。详见 ADR-0056。

新checkpoint使用Columnar Base v3与Manifest v4。默认payload页为32 KiB、合并读取extent为1 MiB、压缩为raw；已在目标工作负载完成认证的部署可显式选择adaptive Zstandard level 1或LZ4 fast block，高熵或节省不足12.5%的页会自动回退raw。incremental encoder内存只保留一个row group，按ResourceID history原子切段；发布前会逐个重开并深度校验descriptor、page双CRC与MVCC顺序，先发布不可变`.cvseg`/必要residual run，再原子替换`base/MANIFEST.json`；旧snapshot通过`Arc` view继续读取原视图。备份开始前重新验证Manifest的精确Base/run集合、文件类型、resource/commit coverage、长度、CRC和强摘要，损坏时fail-closed。既有Columnar v2、v1 JSON、扁平v2和单Base v3 Manifest可打开，并在下一次checkpoint自然迁移。

`/metrics.storage_payload_codec` 汇总当前活动 Base/Run reader 打开及随后读取实际发生的 `raw_pages/compressed_pages`、预筛选/尝试/接受/回退、encoded/decoded CRC calls/bytes、codec input/output/failures 与错误。reader 被维护切换后计数随活动视图更新，不是进程永久累计值；编码侧同口径由库接口 `SegmentEncodeStats.payload_codec` 随每个输出返回，调用方必须在自己的维护/作业账本中持久汇总。计数是不读逐页时钟的工作量，不等于 CPU 时间或物理盘字节；`encoded_crc_calls = raw_pages + compressed_pages`、`decoded_crc_calls = compressed_pages` 应持续成立，异常表示实现或采集漂移。

ADR-0045 引入逻辑对象投影：旧库首次 `Database::open`（包括通过该入口运行的离线命令）会检查 coverage；缺失或落后时由已校验的事务历史生成 Resource/Claim 对象与历史 closure，流式重写 Base 并原子切换 Manifest，不增加业务 commit。升级前保留完整备份并预留旧活动集合与新输出同时存在的空间。迁移中途失败不覆盖冲突版本，未引用输出由正常 orphan 协调处理；未知投影版本、coverage 超前或现有对象内容冲突会阻止启动。不要手工修改 coverage 来跳过迁移。当前迁移仍需要完整 Engine 恢复及历史键/引用排序内存，不适用于宣称已完成的超内存部署；降级使用升级前完整备份，不在活动目录混用新旧 writer。

服务与离线checkpoint均接受`--payload-compression raw|adaptive-zstd-level1|adaptive-lz4-fast`、`--payload-page-bytes`和`--read-extent-bytes`；服务对应环境变量为`COGNIVIUM_PAYLOAD_COMPRESSION`、`COGNIVIUM_PAYLOAD_PAGE_BYTES`和`COGNIVIUM_READ_EXTENT_BYTES`。limits不合法会在开库前失败。压缩只影响后续新写Base/run，reader始终按每页持久codec读取已有混合文件。变更生产参数前先用相同数据分布和持久介质运行columnar benchmark，并保留raw回滚配置；当前共享虚拟盘数据不授权切换默认值。

启用 adaptive 策略时，Columnar 与 recovery pack writer 使用版本化 sampled-correlation `(1,1)` 先做有界收益探测；它能识别已验证的长周期和部分噪声结构，随机页仍在创建 codec session 前回退 Raw。reader 不依赖探测器，已有页继续按持久 codec/version 与 CRC 解码。运维 CLI 不开放未认证探测器选择；库嵌入方配置未知扩展 key 会在数据根或输出产生前失败。监控 `compression_probe_calls`、`compression_probe_input_bytes`、`compression_prescreen_rejected_pages`、`compression_attempts`、`compression_accepted_pages` 和 `compression_fallback_pages`；应满足 calls = rejected + attempts。完整 writer CPU 与目标介质 A/B 未通过时不得仅凭压缩率切换默认策略。

post-checkpoint delta 达到 soft row/byte 阈值会自动发布独立校验 run；相邻同层 run 达到 fan-in 后由流式 k-way compaction 级联合并。维护快照区分 logical head、Base watermark、durable delta watermark、Base 段/行/bytes 分布、point 路由触碰数、row-group cache occupancy/eviction、checkpoint 与 compaction 输入/输出/缓冲/耗时、各 level 文件、retired debt、lease skip、quarantine/purge、活动/受管 bytes、物理放大和最近错误。新 Manifest 切换后，旧 Base/run 等 reader lease 释放才移入 `base/quarantine/`，再按 grace、文件数和字节预算有界删除；启动会协调严格受管 orphan，未知文件、symlink、特殊文件或目录使启动 fail-closed。备份在复制完整活动集合期间持有 maintenance lease。达到 memtable/run/Base 或目录 bytes/entry hard limit 时返回可重试 backpressure，失败维护不改变活动 Manifest。不得手工删除 Base/run/quarantine/WAL 文件或编辑 Manifest。

目录 capacity、maintenance metrics 与 generation 使用 64-entry 流式 fold；启动恢复和 quarantine purge 因为必须完整 preflight/排序，使用受父级 retained root 计费的有界 collection。一次 freeze、一次 compaction iteration 或一次 global/history/range checkpoint 只建立一份 root+quarantine capacity/generation inventory；各 Base/Run 在 staged create 前按最坏峰值准入，完成编码后以实际 bytes 推进，Manifest 再做常数时间准入。inventory 不落盘、不跨 maintenance guard 缓存，失败后的下一操作重新扫描真实 namespace；不得用累计 metrics 或手工目录修改代替该权威扫描。

`--storage-metadata-scan-memory-bytes` / `COGNIVIUM_STORAGE_METADATA_SCAN_MEMORY_BYTES` 默认 67108864；必须容纳 `max_directory_entries`、255-byte name policy 的最坏 collection 加一个量子，否则开库前返回 `INVALID_STORAGE_CONFIG`。运行时不足返回可重试 `STORAGE_METADATA_MEMORY`，释放竞争额度后可重试，不应把它当成损坏或通过删文件绕过。监控 `storage_metadata_scan_memory.{used,peak,limit}`、`storage_metadata_scan_memory_rejections`、`storage_output_inventory_scans_total`、`storage_output_inventory_admissions_total` 与 `storage_output_inventory_reused_admissions_total`；静止后 memory used 应为零，多输出维护的 scans 应按操作数而非输出数增长。持续 memory 拒绝或 reuse 长期为零而多段输出很多，说明预算/目录上限或调用路径异常。

`max_cached_row_groups` 与 `max_cached_row_group_bytes` 是每个数据库唯一 cache pool 的硬上限，不是每个 Base/run reader 的独立额度。监控 registered segment/group/estimated bytes 与 resident group/estimated bytes：前者是活动不可变内容的完整 decoded footprint，后者是 map 当前持有的 cache。`row_group_cache_resident_memory_{used,peak,limit}_bytes` 还包括已逐出但被 cursor pin 的 owner 与在途 duplicate loader；`transient_memory_*` 覆盖绕过 cache 的完整 group decode。两组 used 与 filter cache used 都同时计入 process retained 父池，历史 peak 不得简单相加。父池不足时在 source read 前返回可重试 `COLUMNAR_CACHE_MEMORY`；释放竞争 reservation 或旧 pin 后可重试，不要把它当作介质损坏。活动集合超过 cache 上限时 point 自动改走选择性解码，scan 使用单 group transient owner，resident 不增长。持续 duplicate decode、pinned eviction skip、transient load 或 memory rejection 表示并发热点、长 cursor 或额度不匹配，需要先 profile，再决定分片或 admission 调整。

## 受管只读副本在线追赶与回收

受管根必须显式使用：

```text
cogniviumd serve \
  --data-dir /srv/cognivium/replica \
  --access-mode read-only-replica \
  --managed-replica \
  --api-keys-file /run/secrets/cognivium-api-keys
```

未指定 `--managed-replica` 时，`--data-dir` 仍按普通数据库目录解释。受管模式默认每1秒读取一次小型 `REPLICA-CURRENT`；可用 `--replica-refresh-interval-ms` / `COGNIVIUM_REPLICA_REFRESH_INTERVAL_MS` 在100～300000 ms内调整。只有指针变化才扫描有界 generation 名称、完整验证从活动代到当前代的父链，并在 blocking pool 打开和 verify 最终数据库。刷新失败会令 `/health/ready` 返回503，但既有 Router 及已开始查询仍持有原 generation；`/health/live` 只报告进程存活。

旧代默认每60秒执行一次低优先级回收，每轮最多8代。`--replica-reclaim-interval-ms` / `COGNIVIUM_REPLICA_RECLAIM_INTERVAL_MS` 接受1000～86400000 ms，设为0显式关闭；`--replica-reclaim-max-generations` / `COGNIVIUM_REPLICA_RECLAIM_MAX_GENERATIONS`范围1～256。回收与刷新在同一串行维护任务中按独立截止时间执行，不会并发制造单盘随机删除流。回收器持有发布锁，要求服务活动代与CURRENT相等，永不删除CURRENT；每个旧代验证Manifest及精确namespace路径/长度后尝试独占其`database/LOCK`，不读取待删payload且不把删除证明冒充内容scrub。查询、备份或另一只读进程持有共享锁时只记录lease skip，释放后后续轮次重试。完整内容校验由切换最终候选、管理`verify`与scrub承担；认证Manifest链和未来分块Merkle边界见ADR-0225。

后台渐进完整性覆盖必须额外显式设置`--replica-scrub`或`COGNIVIUM_REPLICA_SCRUB=true`；默认关闭。生产配置至少同时审查`--replica-scrub-control-memory-bytes`、`--replica-scrub-tree-memory-bytes`、`--replica-scrub-payload-bytes`、`--replica-scrub-leaves`、`--replica-scrub-sidecar-bytes`、`--replica-scrub-sidecar-page-bytes`、`--replica-scrub-sidecar-cache-slots`、`--replica-scrub-deadline-ms`、`--replica-scrub-interval-ms`和`--replica-scrub-failure-backoff-ms`。首次处理一个Merkle文件仍顺序强摘要完整sidecar并重算树，随后只常驻固定数量的sidecar页；页大小必须是4 KiB～1 MiB的二次幂，槽数为2～64，并一起计入tree父内存上限。每批只证明实际读取的连续叶，持久cursor最终覆盖完整generation；它不替代激活时的完整校验或管理full verify。payload或sidecar损坏会把`/health/ready`置为503并保持当前代故障标记，只有完整验证的新generation成功切换后才清除；资源背压、deadline或暂时I/O失败只令scrub状态不健康并按失败间隔重试，不应误摘健康查询。不要手工修改`maintenance/scrub/SCRUB-CURSOR.json`，也不要把cursor时间戳或Merkle root解释为未读取范围已经健康。

删除路径固定为`generations/<name> -> staging/gc-<name>-<uuid> -> remove`，rename后分别同步`generations`和`staging`，删除后再次同步`staging`。进程退出遗留的规范私有目录由下次发布者在完整namespace预检后清理；未知项、symlink或特殊文件会阻止任何清理。禁止手工删除`generations`、`staging`、`REPLICA-LOCK`、`REPLICA-SERVICE-LOCK`或数据库`LOCK`。发布锁竞争仅延后本轮GC，不应把健康查询摘流；损坏或同步错误需要保留目录取证并调查介质。

逻辑回收字节不是文件系统即时可用空间或leaf-device写入量。容量告警应同时观察文件系统`f_bavail`、generation数量、lease skip持续时间、installer增长预留和设备队列。自动回收不协调受管根之外的手工硬链接、未遵守锁协议的工具、远端备份或legal hold；这些引用必须由部署保留策略管理。物理HDD上线仍需按目标型号、cache状态、query/checkpoint干扰和双原生架构测量回收对P99的影响。

## 故障处置

Manifest 发布尝试替换活动指针之后发生 I/O 错误或安装未完成，进入不可在进程内清除的恢复隔离状态：指标 `storage_publication.recovery_required=true`，`first_failed_phase` 为 pointer_replace/directory_sync/memory_install；readiness 失败，后续写入、索引维护、checkpoint、backup 和存储回收返回 `STORAGE_RECOVERY_REQUIRED`，HTTP 503 且 `retryable=false`。不要把它当作临时背压重试、手工清理 orphan 或回写旧 Manifest。停止写流量并保存整个数据库目录，检查介质与 I/O 故障原因，恢复存储服务后关闭并重开数据库；重开先验证当前可见的完整 Manifest/文件集合，再同步 Manifest 与目录，最后才协调孤儿文件。屏障失败会拒绝启动且不执行该次启动回收。

已经成功提交、随后自动 freeze 失败的业务事务仍返回原成功结果，旧只读视图与幂等记录保留，下一笔事务在 WAL 前被拒绝。不要更换幂等键重写；重开后用原键确认结果。操作前的 prepare 维护若失败，则该候选没有进入 WAL。捕获的快照不因发布失败失效；panic/锁损坏时新请求可能拒绝，不承诺进程继续可服务。完整故障范围与真实断电认证边界见 [ADR-0053](adr/0053-publication-uncertainty-fencing-and-recovery-seal.md)。

`--memtable-retained-bytes` / `COGNIVIUM_MEMTABLE_RETAINED_BYTES` 设置数据库唯一 delta retained pool，默认 2 GiB，0 非法。指标为 `storage_memtable_retained_bytes`、`storage_memtable_retained_peak_bytes`、`storage_memtable_retained_limit_bytes`；`storage_memtable_bytes` 仍是活跃行的 logical bytes。快照不复制树或 payload，但长读者会保留旧节点；flush/checkpoint/迁移后活跃行可为 0 而 retained 非 0，这是正常 pin。达到限额返回可重试 `STORAGE_BACKPRESSURE`；释放旧 reader 后才恢复额度，不能靠新建 memtable 绕过。估计覆盖节点、entry、行、各自所有的 buffer 和保守分配开销，不等于 allocator RSS 或进程上限。

存储 `prepare` 在 WAL 前验证并构造拥有真实 reservation 的 delta 候选，`publish` 只安装该候选。容量不足时可先维护已提交前缀再重试一次，仍不足则 HTTP 503、`STORAGE_BACKPRESSURE`、`retryable=true`；该准入拒绝不追加 WAL、不消耗提交序号或幂等键，readiness 保持正常。释放旧 reader 后可以直接以同一幂等键重试；额度小于最小事务时需合理调整配置。`storage_prepared_write_pending` 表示有未消费凭证；期间竞争 prepare、checkpoint/flush/compact/reclaim/backup 返回 `STORAGE_WRITE_PENDING`，不阻塞等待凭证，snapshot/head/metrics 仍可读。库调用者必须发布或 Drop 凭证，不能永久泄漏。

上述保证只针对 WAL 前的 delta 准入失败。真实 WAL I/O、锁损坏或 WAL durable 后异常不能当成明确回滚；存储发布落后时仍进入 not-ready/受控重放，保留原幂等键查询提交结果，不能换 key 盲目重写。请求解析、WAL 编码、Engine State 和部分恢复工作集尚未纳入全进程 governor；Provider 索引已按 ADR-0081 单独治理。当前版本仍为 Production Preview。详见 [ADR-0047](adr/0047-pre-wal-admission-and-owned-prepared-publication.md)。

服务和离线 checkpoint 的 `--row-group-cache-bytes` / `COGNIVIUM_ROW_GROUP_CACHE_BYTES` 设置唯一 resident pool 的 byte 上限，默认 64 MiB，0 为非法值。超预算 point 按 ADR-0044 先归并 Base/Run/memtable 可见头部，仅物化 winner；完整集合可容纳时保留整行 cache 策略。该额度是进程父池下的局部上限；transient decode 可借用父池剩余量但不能越过进程硬边界。Engine 恢复状态仍有未纳管占用，Provider 索引使用另一父级子池；不能只凭 row-group cache 一项宣称进程内存完成治理。

- current segment 尾部不完整 WAL：启动时忽略，随后 append 前截到最后有效偏移。
- sealed segment hash chain 或任意中部 CRC/marker 错误：启动失败，保持数据不变；从已验证备份恢复。
- checkpoint 校验失败：不得绕过验证手工提高 watermark；恢复旧的已验证 Manifest 或整库备份。
- 磁盘只读或同步失败：先区分 WAL 前失败、WAL 结果不确定和已提交后的维护失败；不能统一推断事务回滚，按上面的隔离与原幂等键流程处理。
- 索引异常：重启从 WAL 重建；主数据校验失败时不要继续写入。

## 容量

持续监控 WAL segment 数、current segment 大小、`storage_head`、`storage_durable_delta_watermark`、`storage_retired_pending`、`storage_managed_bytes`、`storage_physical_amplification_millis`、`index_delta_seq` 与 durable commit sequence 之间的差值。`max_storage_directory_bytes` 必须至少容纳活动 view、一次配置上限输出和 Manifest 临时文件；`max_directory_entries` 还要容纳活动 run、输出与临时 entry。持续 lease 会使物理放大暂时高于 1×，应定位长查询或备份，而非绕过 lease 删除。仍需预留至少一份完整备份的额外空间。当前实现未自动回收 checkpoint watermark 之前的 WAL；在归档/备份保留策略完成前不得手工删除 segment。

索引运维接口只允许映射到保留租户 `system` 的 API key。先创建 shadow generation，确认状态为 `ready`，再携带 `expected_active_generation` 激活；该字段是防止并发运维覆盖的 CAS 条件。监控全文/向量/资源/Claim 图 generation、各自 delta sequence，以及 artifact open/fallback/quarantine 指标。回滚只接受 catalog 中仍为 `retired` 的 generation，并在提交前验证实际 handle；进程重启或 handle 落后时会从已校验制品追平或从权威状态降级。

Claim 图逻辑索引名为 `claim-graph`。生产环境应显式 build/activate 持久 generation；健康输出中的 runtime/catalog generation、水位和 rebuild reason 必须一致。GraphRAG trace 的 `graph_index_generation`、`graph_access_operator` 和 `graph_adjacency_visits` 可用于区分 `CsrCscGraphExpand` 与 `AuthorityGraphExpand`。当前图 artifact 只保存可重建 Claim incidence，不保存 Evidence、ACL 或正文；备份和恢复后仍须由 Engine 对候选执行 tenant、状态、system/valid-time 与 Evidence 权威复核。

`POST /v1/indexes/{index_id}/reclaim` 只回收超过 commit-age、保留数量且没有 reader lease 的 retired generation。生产建议至少保留一个 retired generation、1,000 个提交窗口和 24 小时 quarantine grace。响应中的 `leased_generations` 表示仍有查询 pin，应在负载结束后重试；`physical_pending` 非零表示逻辑回收已提交但文件隔离或 purge 尚待重试。`reclaimed` 是终态，不能回滚。禁止绕过接口直接删除 `index-artifacts/generations` 或 `quarantine`；备份与回收由同一管理锁串行化，备份不会引用 reclaimed 制品。

持久全文/向量 delta 超限后，已确认写入仍保留在权威存储，失败 channel 会立即切到精确 oracle 并进入 rebuild queue。用 system 身份读取 `GET /v1/indexes/health` 检查实际 runtime/catalog generation、reason 和 retry 时间；`POST /v1/indexes/maintenance/run` 可执行一个有界任务。服务默认每 1,000ms 调度一次，可用 `COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS=0` 禁用自动 tick 以配合人工维护窗口。持续 `blocked` 表示 provider config 与当前数据不兼容，需要构建显式新配置；不要反复重启规避。

ADR-0424可在同一维护入口显式启用[后台隔离清理](BACKGROUND_ARTIFACT_PURGE.md)。
默认关闭、grace默认一年；每tick只推进一窗，空rebuild队列也能推进。
缩短全局grace会提前删除旧隔离目标，不是持久逐代保留承诺。响应中的
attempted/success仍是rebuild结果，不表示purge全根完成；pending累计尝试不作
live generation gauge。只读拒绝物理维护，完整生命周期与生产认证仍待完成。

普通及绑定隔离按ADR-0425在rename前用同一有界metadata清单计量；扫描失败
不改写为成功，损坏/嵌套/超上限返回的moved_bytes=0表示未认证，不表示目标
为空或物理删除完成。详见[统一清单边界与证据](QUARANTINE_INVENTORY_VERIFICATION.md)。

ADR-0426使后台已修改的单树跨窗口保持独占，直到完整收据/父sync完成；原
namespace锁仍逐窗释放，其他代际可继续发布/隔离。不要尝试给已部分删除的
隔离树新增reader lease；未修改busy仍延后。保留保护不刷新I/O期限或逃逸原
账户，sealed/故障仍须报告，取消与退出后的持久计量尚未验收。见[保护边界](BACKGROUND_MUTATION_PROTECTION_VERIFICATION.md)。

受管只读副本服务必须同时设置`COGNIVIUM_ACCESS_MODE=read-only-replica`与`COGNIVIUM_MANAGED_REPLICA=true`，此时`COGNIVIUM_DATA_DIR`指向由 `cognivium-replica-admin seed` 建立的受管副本根，而不是其中的数据库目录。服务取得独立服务锁、解析并完整验证 CURRENT generation；内核拒绝所有提交、checkpoint 和维护发布，服务不会启动
索引维护 tick；`/health/ready` 只表示可读，是否可写必须查看 metrics 的 `writable`。`READ_ONLY_REPLICA`
是非重试冲突，不能通过重复请求或重启绕过。服务默认每1,000ms只读取一次有界CURRENT指针，可用
`COGNIVIUM_REPLICA_REFRESH_INTERVAL_MS`在100～300,000ms内调整；指针变化后才在blocking pool完整验证候选并切换，不能靠缩短轮询绕过HDD I/O治理。
只读服务不会自动执行promotion、远端旧主隔离或故障切换；人工晋升必须使用后述外部栅栏流程。禁止把同一个仍在变化的主库目录直接作为副本目录打开。
未设置`COGNIVIUM_MANAGED_REPLICA`时，既有的直接数据库目录只读服务语义保持兼容，但不会观察受管根CURRENT或在线切换generation。

初始副本必须先由一致物理备份执行
`cogniviumd replica-seed --source <backup> --output <new-generation>`。目标父目录必须存在、generation本身必须不
存在，且源/目标不能嵌套。命令先完整验证源inventory和BLAKE3，再按冻结manifest顺序复制、复核源摘要、写后
回读目标、同步文件/目录并发布完成标记，最后再次完整验证目标。命令失败后不要手工补齐或覆盖输出；删除或隔离
失败目标并换新路径重试。只有命令成功返回的generation才可用`read-only-replica`启动。

### HTTPS复制来源镜像到本地spool

先创建位于持久文件系统的空spool和仅owner可读的token文件；不要把`/tmp`或tmpfs用作生产spool或性能证据：

```bash
mkdir -p /data/replication-spool
install -m 600 /secure/input/replication.token /run/credentials/cognivium-replication.token
target/production/cognivium-replication-mirror sync \
  --source-url https://primary.example:8443 \
  --token-file /run/credentials/cognivium-replication.token \
  --spool /data/replication-spool \
  --bootstrap-head 1000 \
  --cycle-deadline-seconds 21600
```

`bootstrap-head`必须等于该spool首次建立时的可信备份head；它会永久进入耐久镜像锚，后续运行必须保持相同。默认拒绝明文HTTP、redirect、来源/term/seed漂移、
commit gap和摘要链变化。token路径必须是绝对路径、非symlink regular file，在Unix上不得有group/other权限；token不会写入状态或回执。成功stdout是一行JSON，
`caught_up=true`仅表示spool达到本次远端status head，不表示受管副本CURRENT已安装。

常驻模式复用同一协议，追平后轮询，可重试网络错误指数退避；SIGINT/SIGTERM取消时未完成package仍由耐久ledger恢复：

```bash
target/production/cognivium-replication-mirror run \
  --source-url https://primary.example:8443 \
  --token-file /run/credentials/cognivium-replication.token \
  --spool /data/replication-spool \
  --bootstrap-head 1000 \
  --poll-interval-seconds 5 \
  --retry-initial-seconds 1 \
  --retry-maximum-seconds 60
```

同一spool只允许一个镜像session。package/page/record/encoded/decoded、暂存总量、codec内存、capacity reserve和每周期deadline都有非零硬上限；
单个next package超过周期上限会失败而不是部分下载。明文loopback仅可在隔离测试中显式使用`--allow-insecure-loopback`。

### 受管只读副本离线运维

先以来源库固定head的已验证备份初始化受管根；目标根必须不存在，所有路径必须为绝对路径：

```bash
target/production/cognivium-replica-admin seed \
  --replica-root /data/cognivium-replica \
  --backup /backup/source-head-1000 \
  --lineage production-lineage \
  --source primary-a \
  --term 1
```

generation格式默认且仍建议保持`v1`，直到目标平台完成物理HDD与双原生认证。需要执行受控V2验证时，必须在`seed`、后续每次`install`、`verify`、`promote`以及服务启动中一致地显式传入generation配置；配置缺失、算法不匹配或V2退回V1都会失败关闭，不会静默降级。内置单遍Merkle模式示例参数为：

```text
--generation-format merkle-v1
--generation-merkle-leaf-bytes 1048576
--generation-merkle-minimum-payload-bytes 8388608
--generation-memory-bytes 134217728
--generation-tree-maximum-resident-bytes 134217728
--generation-tree-maximum-sidecar-bytes 67108864
--generation-merkle-total-sidecar-bytes 67108864
```

`flat-v2`可用于验证V2格式但不会创建Merkle sidecar。生产服务使用对应的`COGNIVIUM_GENERATION_FORMAT`、`COGNIVIUM_GENERATION_MERKLE_LEAF_BYTES`、`COGNIVIUM_GENERATION_MERKLE_MINIMUM_PAYLOAD_BYTES`、`COGNIVIUM_GENERATION_MEMORY_BYTES`和上限环境变量；不得只在seed命令设置。Merkle构建使用单次payload顺扫和逐层私有scratch，容量准入同时覆盖全部最终sidecar及串行构建中的最大逐层allocation峰值。回执中的`generation`对象记录格式版本、payload/sidecar总量、builder/readback resident峰值、最大逻辑scratch及容量permit；成功返回时scratch已经删除，幂等命中时本次未执行的峰值和permit为零。

将已经由正式下载器完整发布的本地package spool推进到精确包边界。安装发布锁与在线服务锁相互独立，因此服务可继续读取旧generation；同一时刻仍只允许一个installer：

```bash
target/production/cognivium-replica-admin install \
  --replica-root /data/cognivium-replica \
  --package-spool /data/replication-spool \
  --target-head 1250 \
  --deadline-seconds 21600 \
  --generation-growth-reserve-bytes 8589934592
```

命令冻结连续package计划，先准入package/record/page/encoded/decoded、plan/apply memory及新generation增长上限，再在私有clone中应用WAL、正常恢复、
完整校验并原子推进CURRENT。target落在包中间、链断裂、身份或term漂移、资源不足、目录重叠和锁竞争都会失败关闭。重复安装到相同head返回零package幂等回执。

来源不提供本地package spool、但运行受管只读服务时，可在停止目标副本服务后执行远端差异修复。来源API key必须具备`replica`角色；来源origin默认必须为HTTPS。凭据只能放入绝对路径、非符号链接、仅owner可读的regular file，命令行不接受明文token：

```bash
install -m 0600 /dev/null /run/secrets/cognivium-repair-token
# 通过部署系统把token写入上面的secret文件，避免shell历史和进程参数泄露。
target/production/cognivium-replica-admin repair \
  --replica-root /data/cognivium-replica \
  --source-url https://replica-source.internal.example \
  --bearer-token-file /run/secrets/cognivium-repair-token \
  --deadline-seconds 3600 \
  --connect-timeout-seconds 5 \
  --request-timeout-seconds 30 \
  --repair-io-max-data-bytes 2252074691592192 \
  --repair-io-max-metadata-operations 100000000
```

`repair`在一个离线独占锁内完成远端Manifest发现、Merkle差异规划、资源准入、耐久文件执行、真实Engine只读语义证明和journal/CURRENT发布。相同execution digest的未完成workspace按固定合同恢复，只预留未落盘容量；重复指向已经成为CURRENT的完整相同Manifest会返回`already_current`。发布成功先原子写入并读回根目录`REPLICA-REPAIR-AUDIT.json`，再把终态journal改名为严格的私有GC名称并按最多三个成员有界删除；该文件仅保存最近一次修复确认，长期审计须持久化stdout receipt。重开会删除不确定的`.next`、完成已确认GC，并迁移最多256个旧终态journal；未知成员、损坏audit或非认证CURRENT后代均零删除失败。禁止手工删除或修改audit、`staging/repair-*`、`repair-publish-*`和`repair-publish-gc-*`来绕过恢复证据。stdout是一行不含凭据的版本化JSON。来源只服务当前代，因此来源在恢复期间继续前进会按身份冲突失败；`--allow-insecure-loopback`只允许本机隔离测试，远端明文HTTP始终被拒绝。V2副本必须追加与seed一致的generation参数。

资源子回执封印本次调用的本地读写I/O、metadata、operation父内存峰值、来源Manifest/extent请求数，以及请求
header/body和成功响应header/body字节，并与只读语义收据分阶段保存。HTTP来源还返回排除Bearer的配置摘要、
`transfer_layer=http_application`和`http_application_complete=true`；该标记只证明协议代码构造或核验的应用层分项。
资源格式4另保存`local_resolver`、`bootstrap_metadata_operations`、两阶段总量及
`resolver_bootstrap_complete`。首次设备身份解析受deadline和次数上限约束，但因设备域尚未知不会伪装成已经过设备
队列；域建立后的resolver调用进入governed metadata。两者之和受同一个`repair-io-max-metadata-operations`硬上限。
两个`repair-io-max-*`参数省略时使用策略派生的
保守默认值，设为0会在CLI解析阶段拒绝；新workspace的完整execution上界必须适配剩余请求预算。
`already_current`先持共享只读租约完成Manifest比较和内容认证，本地写与extent请求都必须为0。回执中的
`transport_wire_complete=false`表示Host/代理自动字段、HTTP framing/压缩、DNS/TCP/TLS、重传及socket buffer尚未由
通用SPI计量，不得把已封印的Request HeaderMap、HTTP应用层或extent逻辑字节解释为完整网络开销。

发布前后可独立执行与repair完全相同的Engine语义证明，而不创建workspace或修改当前代：

```bash
target/production/cognivium-replica-admin certify-repair-semantics \
  --replica-root /data/cognivium-replica \
  --deadline-seconds 1800 \
  --generation-io-max-data-bytes 274877906944 \
  --generation-io-max-metadata-operations 10000000
```

命令持有共享root租约，冻结CURRENT、完整执行receiver/namespace/Engine/provider/query/authority证明，并输出绑定generation、profile和确定性proof execution的JSON receipt。资源子回执分别保存CURRENT/Manifest/generation验证的只读I/O账本、Engine语义收据、两阶段checked读/metadata总量及operation父内存limit/peak；成功返回前要求observer封印且父池当前使用量归零。两个`generation-io-max-*`参数省略时使用数据库派生的保守默认值，设置为0会在CLI解析阶段拒绝。V2副本必须追加与seed一致的generation参数。该命令可在共享租约可取得时运行，但不是repair成功的替代条件，也不授权手工切换CURRENT。系统调用认证入口为`COGNIVIUM_EXPECTED_NATIVE_ARCH=x86-64|arm64 ./scripts/test-repair-semantic-zero-write.sh`；它拒绝`/tmp`、tmpfs、缺失`strace`、架构不符、ptrace受限或任一写/同步/异步I/O系统调用。

Merkle range恢复以双槽ledger记录为完成下界。崩溃时payload可能已经写入但尚未记账一个canonical下一
range；重开会重新证明已记账前缀和更后续basis范围，再完整重拉、覆盖并同步该下一range。不要手工回滚
payload、编辑ledger或把工作目录复制成可见generation；超过一个range的写前、未来范围变化或sidecar身份
漂移都会失败关闭并保留现场。

发布或启动服务前可执行只读全量验证：

```bash
target/production/cognivium-replica-admin verify \
  --replica-root /data/cognivium-replica
```

成功stdout是一行版本化JSON；非零退出码不得通过手工切换CURRENT绕过。在线服务将在下一轮观察到CURRENT变化，完整打开、verify并校验父链/身份/head后切换新请求；切换前已开始的请求持有旧generation lease直到结束。`verify`需要取得服务锁，独立全量验证时应先停服务。该流程提供异步只读generation热切换；旧generation不得手工删除，服务本身也不会自动选主或自动晋升。

### 外部栅栏约束的人工晋升

只有具备停止旧主写入、隔离旧主存储或撤销旧主写租约权限的故障负责人才能执行本流程。数据库不能从本地副本证明远端旧主已停止；必须先在数据库之外完成隔离并保存可审计证据，再运行命令。`--confirm-old-primary-fenced`只是受信任操作者断言，不会发送远端隔离请求。

晋升前应停止向旧主路由写流量，完成外部隔离，确认受管副本CURRENT达到选定RPO，并为新主选择全新的lineage/source。所有路径必须是绝对路径、位于持久文件系统且互不包含；seed和目标第一次执行时应不存在：

```bash
target/production/cognivium-replica-admin promote \
  --replica-root /data/cognivium-replica \
  --seed-backup /backup/failover-20260917-seed \
  --target-database /data/cognivium-primary-b \
  --next-lineage production-lineage-after-failover-20260917 \
  --next-source primary-b \
  --authority-id incident-coordinator \
  --decision-id incident-20260917-0001 \
  --fence-token 42 \
  --authorized-at-millis 1789603200000 \
  --expires-at-millis 1789603500000 \
  --evidence-blake3 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef \
  --confirm-old-primary-fenced
```

授权窗口必须覆盖最终发布时刻，`fence-token`必须来自外部authority的单调决策序列，evidence摘要应指向不可变的隔离记录。正式部署建议通过Engine的`PromotionAuthority` SPI连接仲裁、共享存储lease或签名/KMS服务；内置CLI只适用于受控人工break-glass流程。

命令在受管根发布锁内完整验证CURRENT，生成或验证不可变seed，从seed构建私有可写目标，初始化全新的复制source并写入`replication/PROMOTION.json`，完成数据库与控制状态全量验证后才以no-replace rename发布。seed在授权拒绝或目标构建失败后保留，使用完全相同的decision、时间、路径和身份参数可幂等重试；不同目标内容永不覆盖。若收到`REPLICATION_PROMOTION_PUBLICATION_UNCERTAIN`，先停用该目标并用完全相同参数重试验证，禁止选择第二个目标制造两个新主。

成功后先验证新主及其复制状态，再切换写流量。晋升建立新lineage，旧lineage package会被新副本拒绝；所有既有副本必须从命令产生的seed重新执行`seed`，然后只消费新主package。该流程不提供自动故障检测、自动选主、共识或零RPO同步复制，旧主也不得解除隔离后直接重新加入。

### 可恢复复制 HDD 认证

可恢复复制的介质参数必须先运行显式opt-in门禁，不得在`/tmp`或tmpfs上执行：

```bash
COGNIVIUM_REPLICATION_HDD_ROOT=/mnt/benchmark/cognivium \
COGNIVIUM_REPLICATION_HDD_REPORT=/mnt/benchmark/reports/replication.json \
COGNIVIUM_REPLICATION_HDD_SAMPLES=3 \
COGNIVIUM_REPLICATION_HDD_PACKAGE_BYTES=268435456 \
./scripts/bench-replication-resumable-hdd.sh
```

root必须已存在，report父目录必须已存在且与root同一filesystem，report文件必须不存在。默认candidate覆盖16 KiB～16 MiB页、三codec和三熵，逻辑写入量较大；
只做工具烟测时可分别用`COGNIVIUM_REPLICATION_HDD_PAGE_BYTES`、`COGNIVIUM_REPLICATION_HDD_CODECS`和
`COGNIVIUM_REPLICATION_HDD_DATASETS`提供逗号分隔子集，但这种报告一定不能认证。允许的codec为`raw`、`adaptive_lz4_fast`、
`adaptive_zstd_level1`，数据集为`low_entropy`、`mixed`、`high_entropy`。默认还运行64 MiB payload最大原子record；仅调试工具时可用
`COGNIVIUM_REPLICATION_HDD_INCLUDE_MAX_RECORD=false`关闭，但认证会明确拒绝。物理认证另需设置
`COGNIVIUM_REPLICATION_HDD_CERTIFY=1`、至少30样本、每arm至少1 GiB、`COGNIVIUM_REPLICATION_HDD_HOST_EXCLUSIVE=1`及包含`warm`或`cold`的
`COGNIVIUM_REPLICATION_HDD_CACHE_PROTOCOL`，并仍需另一原生架构报告与互换验证。任何认证拒绝都不得通过缩小矩阵、改成虚拟盘或删除报告字段绕过。
认证进程还会比较编译target、`uname -m`与`rustc host`；容器标签、QEMU用户态运行和交叉编译产物都不能替代对应架构的原生kernel与Rust host。

两个原生组件生成后使用新路径聚合，三个路径都必须是绝对路径，输出必须不存在：

```bash
COGNIVIUM_REPLICATION_HDD_X86_64_REPORT=/evidence/x86/component.json \
COGNIVIUM_REPLICATION_HDD_ARM64_REPORT=/evidence/arm64/component.json \
COGNIVIUM_REPLICATION_HDD_X86_TO_ARM64_RECEIPT=/evidence/arm64/consumed-x86.json \
COGNIVIUM_REPLICATION_HDD_ARM64_TO_X86_RECEIPT=/evidence/x86/consumed-arm64.json \
COGNIVIUM_REPLICATION_HDD_AGGREGATE_REPORT=/evidence/aggregate.json \
./scripts/certify-replication-resumable-hdd.sh
```

聚合成功表示两个原生物理HDD组件、确定性package矩阵及双向制品消费一致；输出仍保持`production_hdd_certified=false`并列出尚缺的warm/cold、
query/checkpoint干扰和部署SLO。不得手工删除这些剩余项或将组件通过改名为生产认证。

六类运行场景在两个架构均生成后，将十二份报告按
`{x86-64,arm64}-{warm,cold}-{idle_qd1,foreground_query_read,checkpoint_write}.json`放入只含这些文件的证据目录，再执行最终聚合：

```bash
COGNIVIUM_REPLICATION_HDD_X86_64_REPORT=/evidence/x86/component.json \
COGNIVIUM_REPLICATION_HDD_ARM64_REPORT=/evidence/arm64/component.json \
COGNIVIUM_REPLICATION_HDD_X86_TO_ARM64_RECEIPT=/evidence/arm64/consumed-x86.json \
COGNIVIUM_REPLICATION_HDD_ARM64_TO_X86_RECEIPT=/evidence/x86/consumed-arm64.json \
COGNIVIUM_REPLICATION_HDD_SELECTION=/evidence/selection.json \
COGNIVIUM_REPLICATION_HDD_OPERATIONAL_REPORT_DIR=/evidence/scenarios \
COGNIVIUM_REPLICATION_HDD_SLO_POLICY=/evidence/deployment-slo.json \
COGNIVIUM_REPLICATION_HDD_PRODUCTION_REPORT=/evidence/production-certification.json \
./scripts/certify-replication-production-hdd.sh
```

全部输入和目录必须为绝对、非symlink路径，输出必须不存在且位于场景目录外。该命令不会生成或补写缺失场景；任一报告、身份、矩阵、cache收据、正确性收据或SLO
不满足时失败关闭或生成明确的SLO拒绝状态。

跨架构制品必须先在producer的持久盘新路径生成，再把fixture目录和control原样复制到另一架构：

```bash
COGNIVIUM_REPLICATION_INTERCHANGE_ROOT=/evidence/x86/fixture \
COGNIVIUM_REPLICATION_INTERCHANGE_CONTROL=/evidence/x86/control.json \
./scripts/run-replication-native-interchange.sh produce

COGNIVIUM_REPLICATION_INTERCHANGE_ROOT=/evidence/copied-x86/fixture \
COGNIVIUM_REPLICATION_INTERCHANGE_CONTROL=/evidence/copied-x86/control.json \
COGNIVIUM_REPLICATION_INTERCHANGE_SOURCE_ARCH=x86-64 \
COGNIVIUM_REPLICATION_INTERCHANGE_RECEIPT=/evidence/arm64/consumed-x86.json \
./scripts/run-replication-native-interchange.sh consume
```

反向在ARM64 produce、x86-64 consume重复一次。producer和consumer都要求clean且相同revision、真实原生kernel/Rust host；输入root/control不得是symlink，
receipt必须不存在。复制工具必须保留文件内容，复制后禁止手工打开或改写ledger；树摘要不一致会在store打开前拒绝。

Context 与 ShapeSet 都是 tenant-scoped、内容寻址的 durable schema。Context 注册时即编译并保存摘要；处理请求必须携带该 tenant 已注册且 active 的 hash。ShapeSet 注册后默认 inactive，必须带 `expected_active_generation` 执行 CAS 激活。激活后所有匹配 target 的 Resource 写入会在 WAL append 前验证，违规请求不会占用 commit sequence。升级前应先注册新 generation、在影子数据上验证，再激活；保留旧 generation 供审计，当前版本尚未提供 ShapeSet 回滚/回收 API。schema 读取要求 `schema.read`，注册、build 与 activate 要求 `schema.manage`；生产应使用 `schema_admin` 与显式 allow/deny 做职责分离，legacy owner 只用于兼容迁移。

Ontology 与 ProjectionSet 同样按 tenant/generation 隔离。Ontology 激活和回滚使用 `expected_active_generation`；ProjectionSet 必须先在固定 semantic snapshot build，只有零失败的 `ready` generation 能激活。`failed` build 不包含部分 rows。Semantic document 更新关闭旧 canonical、derived 和 typed-row system interval；projection failure 会保留 canonical version 并显式记录失败码。恢复会重新执行 compiler/inference/projection 验证 WAL proof，不能通过手工修改 catalog 跳过状态机。

`GET /v1/semantic/documents/{id}/export`使用`semantic.read`权限；`format`可选`compacted_json_ld`（缺省）或`n_quads`，并接受与普通读取相同的`snapshot_seq`。`maximum_bytes`缺省4 MiB、范围1～64 MiB，`deadline_ms`范围1～30,000；超过上限返回可重试503/`SEMANTIC_EXPORT_LIMIT`且不发送部分格式body。成功响应使用真实`application/ld+json`或`application/n-quads`媒体类型、精确Content-Length、`private, no-store`，并以确定性header绑定export profile、dataset/content digest、document version、snapshot和Context generation。历史读取始终使用该文档提交时固定的本地Context；转换在Engine锁外，compacted结果会先重新展开并逐字节核对canonical proof。N-Quads只覆盖无blank-node安全profile，anonymous/null/非法language返回409/`NQUADS_UNSUPPORTED`；不得把该端点描述为完整JSON-LD 1.1、通用RDF canonicalization、派生事实导出或全进程内存治理。
