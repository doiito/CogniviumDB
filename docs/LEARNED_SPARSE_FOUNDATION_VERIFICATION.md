# Learned-sparse foundation 验证记录

日期：2026-09-24
状态：Partial

## 已实现边界

- `index-api::sparse` 定义与 lexical `Analyzer` 分离的 `SparseEmbeddingProducer`、document/query role、模型身份、shape/memory estimate、稀疏 entry/usage和不可替换registry，并定义typed `SparseIndexQuery`、`SparseDocument`、`SparseMutation`。模型身份同时绑定 model、tokenizer、vocabulary BLAKE3；输出只接受严格递增、词表内、有限正权重，`nnz`、输入字节和 token usage 受限。通用index/builder/provider扩展默认fail-closed，runtime typed build/apply仍执行统一内存准入与失败后所有权复核。
- `learned-sparse-model` 对预置只读 bundle 执行 schema、tensor contract、角色、单文件/总大小、规范文件名和摘要校验。Linux 以已打开目录为根、`NOFOLLOW` 打开普通文件，拒绝绝对/多级/`..` member 和 symlink；验证后保留文件句柄，读取时再次校验摘要，避免把路径名当作已验证内容。
- 同一 crate 以 safe Rust 实现 SPLADE++ 后处理：验证 `[token,vocabulary]` shape、0/1 attention mask 和全部有限 logits，计算 `log1p(relu(logit))`、token 轴 max pooling、按 ordinal 稳定提取，并在返回前执行 `nnz` 与候选预算门禁。30,522 vocabulary × 512 token 的 checked memory/shape 公式有固定测试。
- Rust推理adapter仅开启离线 user-defined model 与动态 runtime feature，不包含模型仓库/在线下载 feature。adapter只接受已验证bundle；固定tensor名/rank、token和输入上限、线程数、模型物化上限，并在读取模型和创建session前预检/扣减逻辑I/O budget、持有调用方共享父池的常驻reservation。显式session pool在启动时预创建全部session并预付总模型常驻内存与加载I/O；FIFO ticket、队列hard cap、同一绝对deadline和RAII lease约束并发，快照公开在途/排队峰值与拒绝计数。session建立后还逐行验证UTF-8 vocabulary无重复，且每个行号与tokenizer ordinal、模型声明的vocabulary size完全一致。
- ONNX Runtime 是显式供应链制品：Linux loader 用 `NOFOLLOW` 打开绝对路径，按上限流式读取并扣减 deadline/I/O budget，核对 BLAKE3 后通过 `/proc/self/fd/<fd>` 加载已验证 inode；同进程不同 runtime digest 或绕过该 adapter 的预初始化均失败关闭。
- `index-sparse-core`实现与BM25 position posting分离的resident加权倒排语义oracle。base和delta按tenant/词表ordinal组织，overlay对base执行逐document遮蔽；一个commit先在影子overlay完成身份、稀疏shape、重复key和全局容量复核，再一次发布水位。查询只接受当前水位，按query term ID固定次序累加有限dot-product、按Resource ID稳定破同分，并对唯一候选只扣一次共享预算。
- `ranking`实现不携带raw score的有界RRF。通道顺序先规范化，每通道重复候选、重复通道名、非有限/非正权重及候选上限均失败关闭；Engine现有text/vector融合已改用该共通模块，不再把BM25 overlap或cosine原始尺度混入RRF。
- `index-sparse-paged`按ADR-0282～0285实现独立raw weighted-posting page codec、term/document小根分页目录、连续extent reader、canonical meta、硬上限buffered四文件builder、分页查询、resident delta组合层和通用range Provider。document项保存source commit、entry count与规范稀疏序列BLAKE3；meta绑定模型/配置/水位/shape和三份二进制文件长度及BLAKE3。查询先从共享父池预留目录、extent、解码posting、候选map与结果峰值，再按tenant以f64累加。delta首次触达按需读取base witness，连续commit在影子副本完成update/delete/insert/noop、计数、容量与内存复核后以Arc CAS发布；changed document始终遮蔽base，overlay达到上限明确请求shadow rebuild。查询和overlay retained/staging内存均有父池所有权，目录与posting共享caller/provider双I/O预算，并与resident oracle逐bit比对。Provider另验证规范配置、descriptor/manifest/file set，支持typed query/apply和runtime一字节不足门禁；完整scrub先验证四文件强摘要，再以单叶遍历和每文档增量BLAKE3状态验证term/extent/page链/document/commit/count/digest，内存与I/O不足均失败关闭，成功返回`FullArtifact`。
- ADR-0291已把该Provider切换为生产External构建：typed sparse source逐条产生document，每个document只做一次推理并展开为document/posting tagged records；固定内存chunk、CRC+BLAKE3 run、固定fan-in归并和多遍final emitter输出既有四文件。计划在source消费前冻结memory/scratch/final/workspace，Store逐条复核snapshot/record/input/text shape并原子发布。空输入、multi-run/multi-pass均与buffered oracle逐字节相同，最终range可查询且通过`FullArtifact` scrub；容量计划不足不消费source。
- ADR-0292把所有artifact publisher统一到私有`staging/build-<UUIDv7>`协议：writable open先全量验证再清理已证明归属的残留，一次迁移旧私有布局；发布采用候选目录同步、no-replace安装和两个父目录同步。独立测试装饰器按调用序号覆盖source、scratch、四个final及readback，不向生产配置增加故障开关。
- Engine运行时首切片已按ADR-0286接入：可选配置先于目录副作用验证，模型bundle和摘要固定的原生ONNX Runtime共用加载I/O/deadline预算，inference/query child pool来自数据库共享父内存；bundle identity与Provider config逐字段相等后创建Rust producer registry并注册`builtin.sparse.paged`。默认disabled不读取bundle、不创建session、不改变Provider集合；Debug脱敏路径和原始Provider配置。该运行时本身不隐式创建逻辑索引或开启查询通道，生命周期能力由后续显式切片接入。
- ADR-0286 的typed权威投影已拆入独立Engine子模块：与BM25共享规范Claim检索文本，只选当前Verified/Contested，以O(1)额外内存先计算记录数、文本/输出shape和单次推理峰值，再由同一稳定State迭代顺序逐条执行document-role推理；source commit保留当前Claim版本水位，失败与一字节不足均不泄漏reservation。该模块现由`claim-sparse` External generation构建路径调用。
- `claim-sparse`构建路径已接入通用generation协调器：只接受运行时绑定的规范Provider配置，typed source冻结完整State snapshot水位，经过受治理External build、原子发布、verified-range重开和四文件`FullArtifact` scrub后，再以typed noop连续推进到Catalog提交序号并写Ready。文档最大commit不再被误作快照水位，空authority和长期未修改Claim均有Provider回归。
- active lifecycle已接入：激活/同模型回滚预推进后由共通同步器识别并跳过重复apply；在线提交从`claim_versions`按typed key稳定生成upsert/delete/noop，同一批推理复用于所有retained sparse generation。失败generation被摘除，active通道进入可观测rebuild队列；restart按硬commit/version/memory/deadline门禁逐commit追平，缺少或漂移模型时失败关闭。当前快照执行query-role推理和typed sparse search，候选经权威复核后参与BM25/dense/sparse预融合与graph proximity最终四通道RRF；trace携带候选数、generation和watermark。历史快照不借用当前稀疏索引，返回的Claim也固定为请求快照的权威版本。
- ADR-0293已交付对象安全batch SPI及顺序兼容实现。原生adapter以一次调用处理整个batch并逐项验证输出；Engine在线提交与restart catch-up把连续eligible upsert按模型上限切批，Delete保持顺序屏障。batch文本、请求、输出控制块和tensor峰值在第一次推理前由原父池一次准入，少一字节不会执行producer。
- 同一session pool的锁内快照已接入统一Engine metrics：禁用runtime时字段为`null`，启用时公开configured/available/in-use/queued、并发/排队峰值、acquisition及deadline/queue拒绝累计值。观测句柄与registry共享同一producer所有权，不复制session；指标不包含模型路径、输入文本或tenant信息，也不在读取时重置。
- 所有新增产品源码为 Rust，`#![forbid(unsafe_code)]`；生产请求路径不调用 Python、shell、远程模型 API，也不在首次请求下载模型。其他语言实现只可用于离线 oracle。

## 已执行证据

以下门禁在 Rust 1.98.1、本地 x86-64 环境通过：

```text
cargo test -p cognivium-index-api -p cognivium-learned-sparse-model -p cognivium-learned-sparse-fastembed -p cognivium-index-sparse-core -p cognivium-index-sparse-paged -p cognivium-ranking --offline
cargo test -p cognivium-index-sparse-paged --all-targets --offline
cargo test --locked --offline --profile production -p cognivium-index-sparse-paged --test external_sparse_performance persistent_sparse_external_build_open_query_scrub_profile -- --ignored --exact --nocapture
cargo clippy -p cognivium-index-api -p cognivium-learned-sparse-model -p cognivium-learned-sparse-fastembed -p cognivium-index-sparse-core -p cognivium-index-sparse-paged -p cognivium-ranking --all-targets --all-features --offline -- -D warnings
cargo test --workspace --all-targets --all-features --offline
cargo clippy --workspace --all-targets --all-features --offline -- -D warnings
cargo build --locked --workspace --profile production --all-targets --all-features --offline
./scripts/check-architecture.sh
./scripts/check-formal-docs.sh
```

覆盖 canonical identity、重复 registry、不匹配/重复/非有限稀疏项、SPLADE 数值 oracle、mask/shape/limit/budget、bundle 篡改、路径穿越、symlink、I/O budget、tensor contract、vocabulary/tokenizer ordinal 漂移、resident oracle、tenant隔离、update/delete/insert/noop、事务失败回滚、snapshot/candidate预算、RRF/raw-score隔离，以及batch兼容/上限/内存公式、FIFO公平性、queue hard cap、deadline撤销、panic归还、并发峰值、跨batch/Delete屏障、推理前一字节不足和禁用态metrics。分页目录golden、四文件强绑定、canonical meta、paged base+delta/resident逐bit等价、base witness复用、父池内存先准入、连续水位、extent/fence/计数、损坏、容量和双层I/O预算也已覆盖。External专项还覆盖空输入、96文档multi-run/multi-pass、buffered逐文件字节oracle、query/scrub、容量前置拒绝，以及run header/footer/record损坏。真实多run故障矩阵包含20个Error、8个panic和16个独立进程退出case；Store另覆盖8个发布耐久阶段，并验证严格staging inventory、旧布局迁移、read-only零协调、资源归零和健康重试。新增依赖已锁入`Cargo.lock`；在线模型下载不是依赖feature。

运行时接入后的工作区全目标测试以退出码 0 完成，包含 431 个 Engine 测试与 177 个 replication repair/进程故障矩阵；四通道融合与显式完整性模式切片随后以当前代码执行Engine library 443个测试，结果为438 passed、5 ignored。locked/offline production 全目标构建通过。`cargo audit` 未报告已知漏洞；审计期间发现的 `RUSTSEC-2026-0285` 已通过将 `rustls` 升级至 0.23.45 修复。依赖树仍有 `RUSTSEC-2024-0436` 的 build-time `paste` 不再维护警告，来自 tokenizer 的传递依赖。该警告不冒充漏洞，但在依赖升级或受控替换前保持供应链跟踪项。

ADR-0293批量/会话池实现后的`--workspace --all-targets --all-features`全量回归再次以退出码0完成；其中Engine为440 passed、5 ignored，replication-local为177 passed。全目标production profile构建、全工作区strict Clippy、架构/正式文档门禁、主HTTP E2E、五语言SDK E2E与MCP Server E2E均通过。ignored项仍是需要显式持久报告、物理介质或对端原生架构的门禁，未计作通过。

## External持久盘性能证据（2026-09-25）

在`/dev/sdd1`的`/dev-data` ext4持久路径，以production profile运行10,000 documents × 16 nnz × 30样本。优化前逐record读取报告为[baseline](performance-reports/2026-09-25-learned-sparse-external-before-readahead.json)，配置化256 KiB顺序窗口报告为[当前结果](performance-reports/2026-09-25-learned-sparse-external.json)。两侧均为16个spill runs、2轮merge、13,077,945-byte最终artifact与相同typed查询结果；scratch读取字节为152,611,044/152,632,344，差异0.014%，读取调用从4,140,458降至862（减少99.979%）。build P50/P95/P99由3.545/3.690/3.716 s降至1.884/2.021/2.027 s，即P50/P95分别改善46.9%/45.2%，P50吞吐约2,821→5,307 documents/s；末样本HWM RSS为42,924/42,988 KiB。当前open P50/P95为4.887/8.998 ms，单term query为0.040/0.042 ms，FullArtifact scrub为90.792/163.355 ms。冻结计划现在显式计入两个目录owner与并发reader窗口，代表性External峰值由4,194,304收紧为17,203,200 bytes，而实测进程HWM基本不变。

设备由系统报告为旋转属性1的共享`Virtual Disk`，未做特权cache eviction；当前30次process physical read中仅首样本为4 KiB，其余为0。因此该结果只证明真实持久文件系统上的调用合并与回归边界，不等于物理HDD cold/warm、独占主机、混合干扰或ARM64认证。报告的`source_dirty=true`表示在提交前对当前实现测量，原始样本和环境证据完整保留。

## 尚未关闭

- 尚未用真实 SPLADE ONNX/tokenizer bundle 与签名 ONNX Runtime 运行推理 E2E；当前仅证明 adapter 可构建、供应链边界和后处理 oracle。
- fast runtime 内部后处理的输出还需与本项目 Rust oracle及非 Rust参考向量做真实模型逐项差分；deadline 只能在推理前后检查，ONNX 单次运行的协作式取消仍开放。
- resident加权posting、base+delta语义oracle、可复用RRF、raw posting page codec、term/document分页目录、完整四文件buffered oracle与External builder、父池查询/overlay/build内存、通用typed SPI/runtime治理、range Provider、完整语义scrub，以及Engine可选离线runtime/bootstrap、Provider注册、逐条typed权威source、FullArtifact后Ready构建发布、激活/同模型回滚、在线同步、重启追平和当前快照查询通道已实现。BM25/dense/sparse预融合生成有界图种子，graph proximity以独立rank进入最终四通道RRF；typed strict/best-effort模式使已激活sparse缺失不再静默。Python/TypeScript GraphRAG explain/provenance也已类型化；软件Error/panic/进程退出矩阵已关闭，真实模型全生命周期E2E仍开放。
- 有界批量调度、受限session pool与并发公平性的软件合同已完成；真实模型下的native allocation、进程RSS、pool size吞吐曲线、尾延迟与长稳实测尚未完成，默认pool size保持1。
- 当前没有英文/中文金标 Recall/MRR/nDCG、持久磁盘性能、长稳、原生 ARM64 或物理 HDD 证据。不得据此宣称中文质量提升、生产启用或完整 learned-sparse 已交付。
