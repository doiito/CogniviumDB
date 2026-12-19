# ADR 0286：Engine learned-sparse generation、在线追平与检索边界

- 状态：Accepted；分阶段实现中
- 日期：2026-09-24
- 关联：ADR-0279、ADR-0282～0285、Engine index generation、hybrid retrieval

## 目标与边界

把 Rust learned-sparse producer 和分页 Provider 接入 Engine 的构建、发布、激活、在线提交、重启、回滚、备份恢复与检索路径。新增固定逻辑索引 `claim-sparse`，首个 provider id 为 `builtin.sparse.paged`，domain 为 `Claim`。该通道是 BM25 的语义补充，不替代 BM25、dense vector 或 graph。

Engine adapter 负责把权威 Claim 文本投影成 typed `SparseDocument`/`SparseMutation`；不得把 ordinal/weight 编码进字符串 field、通用 `IndexDelta` 或 lexical `Analyzer`。Provider 继续拒绝 generic build/query/apply，保证模型命名空间不会出现旁路。生产实现保持 Rust；不启动 Python、shell、远程推理进程，也不在首次请求下载模型。

## 运行时配置和供应链

`DatabaseConfig` 增加可选 learned-sparse runtime 配置：绝对只读 bundle 路径、bundle limits、FastEmbed Rust adapter limits、模型加载 I/O/deadline、resident inference memory、paged query memory、generation/online-mutation/catch-up彼此独立但共享父池的内存上限、各阶段deadline、最大catch-up commit/version数量和规范 Provider config。默认 disabled；disabled 时不注册 provider、不创建模型 session，也不改变现有检索结果。

启用时，Engine 在构建索引 registry 前调用 `open_verified_bundle`，完成路径、普通文件、symlink、大小、摘要、tensor contract和模型身份验证，再从进程共享父内存取得独立 inference/query child pool并创建 Rust producer。bundle identity必须与 Provider config中的`SparseModelIdentity`逐字段相等。失败时 writable startup失败关闭；已经存在 active `claim-sparse` 而运行时未配置模型也失败关闭，不能静默换模型或打开不可查询的代际。

CLI/env 只传显式配置，不接受在线模型仓库URL或隐式用户cache。Debug、metrics和错误不得暴露路径内容或模型字节。x86-64/ARM64使用同一manifest身份，但native runtime制品各自接受供应链和原生测试门禁。

## 构建、发布和激活

通用 index management API 保持不变，但 `prepare_index_generation` 对 `LearnedSparse` capability分派到独立模块 `engine/indexes/learned_sparse.rs`。在持有固定权威 State snapshot期间按 `(tenant, claim id)` 排序访问当前 Verified/Contested Claim，使用与BM25相同的规范可检索文本拼接规则，逐条执行 document-role推理并形成typed文档。

构建前先做不保留embedding的shape pass：核对文档数、文本总量/单条上限，逐条调用producer memory estimate并冻结最大推理峰值。build pass通过typed External source逐条执行推理，推理瞬态与单条document所有权来自generation父内存；Provider另对run/merge/layout峰值一次准入。不得收集全量document或posting，也不得在External失败时回退到无治理buffered集合。

发布复用 LocalArtifactStore 的私有namespace、容量permit、Manifest和no-replace原子切换。发布后必须以verified-range重开、执行ADR-0285 `FullArtifact` scrub、追平到当前head、verify，再写 Ready Catalog。任何推理、内存、I/O、容量、scrub或Catalog失败都不产生可激活generation，并保留旧active。

激活、回滚、reclaim、reader lease、quarantine、backup/restore和restart使用现有generation状态机。`validate_index_generation`、`index_domain`、active handle安装和startup reopen显式列出`claim-sparse`，未知provider仍失败关闭。

### Typed 权威投影细节

投影实现位于独立的 `engine/indexes/learned_sparse.rs`，固定版本化文本为 `subject + U+0020 + predicate + U+0020 + object canonical search text + U+0020 + claim text`，与现有 Claim 全文入口共享同一函数，避免通道间文本漂移。只投影当前 `Verified`/`Contested` Claim；先验证并计算全部输入 shape、输出上界、单次最大推理峰值和 typed document 所有权，再从共享父内存的 generation child pool 一次准入。准入失败发生在模型推理前。

shape pass按State中稳定的Claim键序验证所有候选；build source以相同顺序逐条执行document-role推理，不复制Claim集合。`SparseDocument.source_commit` 使用该当前 Claim 版本的 `system_from`，builder必须通过独立typed watermark把artifact总水位绑定到构建时固定 State snapshot，不能从最大document commit推导，否则空库或长期未修改Claim会产生虚假落后水位。推理预算、输出形状、source shape漂移或重复 typed key 任一失败时整体丢弃，reservation与Store私有staging随所有权释放。buffered builder只保留为小输入格式oracle，不属于Engine生产generation路径。

## 在线提交与故障语义

每个已提交权威序号只产生一个typed sparse mutation集合：新/仍可见Claim执行document-role推理并upsert；离开Verified/Contested current view的Claim delete；无相关变更时noop。mutation按key规范排序且一个key每commit最多一次。连续eligible upsert按producer声明上限组成有界推理batch，Delete保持顺序屏障；完整batch瞬时峰值在首次推理前一次准入。推理和apply在WAL/Storage权威提交之后执行；失败不能回滚权威事实，而是标记该generation不健康、进入有界rebuild queue并使严格模式不可使用该通道。绝不在失败后推进虚假watermark或查询base-only结果。

连续apply只允许当前watermark的next commit。协调器在每次commit后先核对runtime watermark：已由build/activate预推进到本次commit则跳过，恰好落后一位才apply，超前或落后多位均失败关闭，避免重复apply或跨gap伪造连续性。typed batch从`claim_versions`而不是仅从current map生成，使重启可逐commit重放历史状态；同一批只推理一次并复用于该模型identity下的所有retained generation。

重启时从artifact base watermark按`(system_from, tenant, claim id)`顺序收集受硬数量和内存上限约束的历史版本，再逐commit投影typed mutations直到固定head；无Claim变化的commit显式noop。catch-up使用单一总deadline，单commit inference/apply各自使用共享截止点与有界candidate/I/O预算，不允许通过逐commit重置deadline绕开总门禁。模型identity或文本投影版本变化必须新建generation，禁止用新模型追平旧ordinal空间。overlay容量耗尽返回shadow rebuild信号，并由现有maintenance退避/合并队列治理。

## 查询、融合和权威复核

`retrieve`在当前snapshot且通道健康时，对原始query执行query-role Rust推理，调用typed `search_sparse`。候选只携带tenant过滤证明，仍必须经过当前权威 Claim状态、valid-time、tenant、policy和Evidence复核。历史snapshot保持权威精确路径，不借用当前稀疏代际。

BM25、learned-sparse、dense、graph四通道先各自截断并保留rank/provenance，再用有界RRF融合；不得直接相加dot-product、BM25或cosine原始分数。响应 trace 增加模型/索引generation、水位、候选数、authority examined/matched、推理/索引降级原因；best-effort模式明确列出缺失通道，strict模式失败。实体精确规则与graph扩展的现有后处理必须在四通道RRF语义稳定后单独版本化，不能冒充稀疏分数。

## 模块与门禁

实现拆为运行时配置/加载、权威投影、generation、sync、query adapter和测试模块；不继续扩大`engine.rs`或`indexes.rs`，每个文件保持3000行以内。

验收至少覆盖：disabled兼容；真实离线bundle Rust推理；build→publish→FullArtifact→activate→query；update/delete/noop追平；推理失败、模型漂移、overlay满、内存/I/O/deadline/容量一字节不足；restart、rollback、reader pin、quarantine、backup/restore；跨tenant/状态/valid-time不泄漏；四通道RRF provenance；HTTP E2E。性能报告必须来自`${PERSISTENT_DIR}`持久盘，拆分tokenize/infer/postprocess/build/query P50/P95/P99、RSS和I/O；原生x86-64与ARM64均通过后才关闭平台门禁。

本 ADR 的External sparse build已由ADR-0291交付；目标中英文金标质量、真实模型全生命周期E2E、物理HDD并发干扰和双原生性能仍须独立关闭，不能由组件功能测试替代。

## 实现状态（2026-09-24）

首个运行时切片已实现：`DatabaseConfig` 可选配置在任何数据库目录创建前完成静态校验；启用时以同一个 deadline/I/O budget 校验离线模型 bundle 和摘要固定的原生 ONNX Runtime，建立共享父内存下相互独立的 inference/query child pool，构造 Rust producer registry，并仅在成功后向 Engine 的不可替换索引 registry 注册 `builtin.sparse.paged`。bundle 与 Provider 模型身份必须完全相等，Provider 配置必须是规范 JSON；路径及原始配置字节不进入 `Debug`，资源耗尽保留可重试背压语义。默认 disabled 的零 I/O/零 session 行为已有回归测试。

当前已进一步注册仅与`builtin.sparse.paged`兼容的`claim-sparse`构建域，并交付受父池治理的typed权威shape pass与逐条推理source、显式snapshot watermark、External multi-run/multi-pass build、容量治理原子发布、verified-range重开、四文件`FullArtifact` scrub，以及连续typed noop后才写Ready Catalog的路径。空authority与document commit早于snapshot的水位合同已有固定测试；计划容量不足在source消费前拒绝，scrub、追平或Catalog失败仍隔离新artifact并保留旧active。

后续生命周期切片已实现active handle安装、同模型回滚、按`claim_versions`逐commit生成upsert/delete/noop、所有retained sparse generation共享一次推理结果、失败摘除与rebuild排队、受总commit/version/memory/deadline约束的restart catch-up，以及当前快照query-role推理和typed查询。同步器统一识别build/activate已预推进的commit并跳过重复apply，对gap或超前水位失败关闭。启动遇到active generation但缺少或不匹配模型runtime时失败关闭；artifact/provider失败遵循既有隔离、降级和维护队列语义。

ADR-0293已将在线同步和restart catch-up的连续upsert接入对象安全batch SPI；Delete继续作为顺序屏障。离线预创建的有界session pool以FIFO ticket、队列上限、同一绝对deadline和RAII lease治理并发，全部session的常驻内存与加载I/O在启动时预付。组件级软件门禁已关闭，真实模型并发吞吐、native allocation/RSS与双原生长稳仍开放。

查询结果经tenant/snapshot验证后仍由权威Claim版本、valid-time和Evidence路径复核；learned-sparse原始dot-product不参与跨通道相加，trace报告候选数、generation和watermark。四通道RRF与严格/最佳努力显式模式已按下述细化设计实现；真实模型build→restart→query E2E及质量/性能证据尚未关闭，本 ADR 继续保持`Partial`。

## 四通道融合与显式完整性模式细化

四通道接入采用两次有界rank-only融合，不将graph规则分数混入RRF。首先将BM25、dense和learned-sparse的独立rank融合并截断为最多`max_candidates`个图种子；graph provider或权威回退以这些种子生成按hop和Claim ID稳定排序的独立graph rank；最后BM25、dense、learned-sparse和graph四个rank在同一硬上限下重新RRF。entity exact仍是RRF之后可解释的强规则，不伪装成第五个检索通道。中间与最终融合都在插入候选map前截断，不得以通道数倍增常驻候选集。

`RetrievalRequest` 新增typed `strict | best_effort`完整性模式，缺省为`strict`。只有Catalog已存在active `claim-sparse`时，learned-sparse才是该请求的预期通道；仅预加载runtime或尚未激活generation不得破坏现有检索。预期通道在当前快照无健康handle、模型不匹配、推理/索引失败，或请求历史快照时，`strict`整体失败并返回稳定原因；只有显式`best_effort`可以省略该通道，且response degradation和trace必须同时列出缺失原因。
