# Learned-sparse foundation 验证记录

日期：2026-09-24
状态：Partial

## 已实现边界

- `index-api::sparse` 定义与 lexical `Analyzer` 分离的 `SparseEmbeddingProducer`、document/query role、模型身份、shape/memory estimate、稀疏 entry/usage和不可替换registry，并定义typed `SparseIndexQuery`、`SparseDocument`、`SparseMutation`。模型身份同时绑定 model、tokenizer、vocabulary BLAKE3；输出只接受严格递增、词表内、有限正权重，`nnz`、输入字节和 token usage 受限。通用index/builder/provider扩展默认fail-closed，runtime typed build/apply仍执行统一内存准入与失败后所有权复核。
- `learned-sparse-model` 对预置只读 bundle 执行 schema、tensor contract、角色、单文件/总大小、规范文件名和摘要校验。Linux 以已打开目录为根、`NOFOLLOW` 打开普通文件，拒绝绝对/多级/`..` member 和 symlink；验证后保留文件句柄，读取时再次校验摘要，避免把路径名当作已验证内容。
- 同一 crate 以 safe Rust 实现 SPLADE++ 后处理：验证 `[token,vocabulary]` shape、0/1 attention mask 和全部有限 logits，计算 `log1p(relu(logit))`、token 轴 max pooling、按 ordinal 稳定提取，并在返回前执行 `nnz` 与候选预算门禁。30,522 vocabulary × 512 token 的 checked memory/shape 公式有固定测试。
- `learned-sparse-fastembed` 仅开启离线 user-defined model 与动态 runtime feature，不包含模型仓库/在线下载 feature。adapter 只接受已验证 bundle；固定 tensor 名/rank、token 和输入上限、线程数、模型物化上限，并在读取模型和创建 session 前预检/扣减逻辑 I/O budget、持有调用方共享父池的常驻 reservation。session 建立后还逐行验证 UTF-8 vocabulary 无重复，且每个行号与 tokenizer ordinal、模型声明的 vocabulary size 完全一致。
- ONNX Runtime 是显式供应链制品：Linux loader 用 `NOFOLLOW` 打开绝对路径，按上限流式读取并扣减 deadline/I/O budget，核对 BLAKE3 后通过 `/proc/self/fd/<fd>` 加载已验证 inode；同进程不同 runtime digest 或绕过该 adapter 的预初始化均失败关闭。
- `index-sparse-core`实现与BM25 position posting分离的resident加权倒排语义oracle。base和delta按tenant/词表ordinal组织，overlay对base执行逐document遮蔽；一个commit先在影子overlay完成身份、稀疏shape、重复key和全局容量复核，再一次发布水位。查询只接受当前水位，按query term ID固定次序累加有限dot-product、按Resource ID稳定破同分，并对唯一候选只扣一次共享预算。
- `ranking`实现不携带raw score的有界RRF。通道顺序先规范化，每通道重复候选、重复通道名、非有限/非正权重及候选上限均失败关闭；Engine现有text/vector融合已改用该共通模块，不再把BM25 overlap或cosine原始尺度混入RRF。
- `index-sparse-paged`按ADR-0282～0285实现独立raw weighted-posting page codec、term/document小根分页目录、连续extent reader、canonical meta、硬上限buffered四文件builder、分页查询、resident delta组合层和通用buffered/range Provider。document项保存source commit、entry count与规范稀疏序列BLAKE3；meta绑定模型/配置/水位/shape和三份二进制文件长度及BLAKE3。查询先从共享父池预留目录、extent、解码posting、候选map与结果峰值，再按tenant以f64累加。delta首次触达按需读取base witness，连续commit在影子副本完成update/delete/insert/noop、计数、容量与内存复核后以Arc CAS发布；changed document始终遮蔽base，overlay达到上限明确请求shadow rebuild。查询和overlay retained/staging内存均有父池所有权，目录与posting共享caller/provider双I/O预算，并与resident oracle逐bit比对。Provider另验证规范配置、descriptor/manifest/file set，支持typed build/query/apply和runtime一字节不足门禁；完整scrub先验证四文件强摘要，再以单叶遍历和每文档增量BLAKE3状态验证term/extent/page链/document/commit/count/digest，内存与I/O不足均失败关闭，成功返回`FullArtifact`。
- Engine运行时首切片已按ADR-0286接入：可选配置先于目录副作用验证，模型bundle和摘要固定的原生ONNX Runtime共用加载I/O/deadline预算，inference/query child pool来自数据库共享父内存；bundle identity与Provider config逐字段相等后创建Rust producer registry并注册`builtin.sparse.paged`。默认disabled不读取bundle、不创建session、不改变Provider集合；Debug脱敏路径和原始Provider配置。该运行时本身不隐式创建逻辑索引或开启查询通道，生命周期能力由后续显式切片接入。
- ADR-0286 的typed权威投影已拆入独立Engine子模块：与BM25共享规范Claim检索文本，只选当前Verified/Contested，预先计算单次推理峰值与全部typed输出上界并从共享父内存一次准入，随后按`(tenant, claim id)`稳定排序执行document-role推理；source commit保留当前Claim版本水位，失败与一字节不足均不泄漏reservation。该模块现由`claim-sparse` generation构建路径调用。
- `claim-sparse`构建路径已接入通用generation协调器：只接受运行时绑定的规范Provider配置，typed builder以独立调用冻结完整State snapshot水位，经过受治理buffered build、原子发布、verified-range重开和四文件`FullArtifact` scrub后，再以typed noop连续推进到Catalog提交序号并写Ready。文档最大commit不再被误作快照水位，空authority和长期未修改Claim均有Provider回归。
- active lifecycle已接入：激活/同模型回滚预推进后由共通同步器识别并跳过重复apply；在线提交从`claim_versions`按typed key稳定生成upsert/delete/noop，同一批推理复用于所有retained sparse generation。失败generation被摘除，active通道进入可观测rebuild队列；restart按硬commit/version/memory/deadline门禁逐commit追平，缺少或漂移模型时失败关闭。当前快照执行query-role推理和typed sparse search，候选经权威复核后参与BM25/dense/sparse预融合与graph proximity最终四通道RRF；trace携带候选数、generation和watermark。历史快照不借用当前稀疏索引，返回的Claim也固定为请求快照的权威版本。
- 所有新增产品源码为 Rust，`#![forbid(unsafe_code)]`；生产请求路径不调用 Python、shell、远程模型 API，也不在首次请求下载模型。其他语言实现只可用于离线 oracle。

## 已执行证据

以下门禁在 Rust 1.98.1、本地 x86-64 环境通过：

```text
cargo test -p cognivium-index-api -p cognivium-learned-sparse-model -p cognivium-learned-sparse-fastembed -p cognivium-index-sparse-core -p cognivium-index-sparse-paged -p cognivium-ranking --offline
cargo clippy -p cognivium-index-api -p cognivium-learned-sparse-model -p cognivium-learned-sparse-fastembed -p cognivium-index-sparse-core -p cognivium-index-sparse-paged -p cognivium-ranking --all-targets --all-features --offline -- -D warnings
cargo test --workspace --all-targets --all-features --offline
cargo clippy --workspace --all-targets --all-features --offline -- -D warnings
cargo build --locked --workspace --profile production --all-targets --all-features --offline
./scripts/check-architecture.sh
./scripts/check-formal-docs.sh
```

覆盖 canonical identity、重复 registry、不匹配/重复/非有限稀疏项、SPLADE 数值 oracle、mask/shape/limit/budget、bundle 篡改、路径穿越、symlink、I/O budget、tensor contract、vocabulary/tokenizer ordinal 漂移、resident oracle、tenant隔离、update/delete/insert/noop、事务失败回滚、snapshot/candidate预算、RRF/raw-score隔离，以及分页目录golden、四文件强绑定、canonical meta、paged base+delta/resident逐bit等价、base witness复用、父池内存先准入、连续水位、extent/fence/计数、损坏、容量和双层I/O预算。新增依赖已锁入`Cargo.lock`；在线模型下载不是依赖feature。

运行时接入后的工作区全目标测试以退出码 0 完成，包含 431 个 Engine 测试与 177 个 replication repair/进程故障矩阵；四通道融合与显式完整性模式切片随后以当前代码执行Engine library 443个测试，结果为438 passed、5 ignored。locked/offline production 全目标构建通过。`cargo audit` 未报告已知漏洞；审计期间发现的 `RUSTSEC-2026-0285` 已通过将 `rustls` 升级至 0.23.45 修复。依赖树仍有 `RUSTSEC-2024-0436` 的 build-time `paste` 不再维护警告，来自 tokenizer 的传递依赖。该警告不冒充漏洞，但在依赖升级或受控替换前保持供应链跟踪项。

## 尚未关闭

- 尚未用真实 SPLADE ONNX/tokenizer bundle 与签名 ONNX Runtime 运行推理 E2E；当前仅证明 adapter 可构建、供应链边界和后处理 oracle。
- fast runtime 内部后处理的输出还需与本项目 Rust oracle及非 Rust参考向量做真实模型逐项差分；deadline 只能在推理前后检查，ONNX 单次运行的协作式取消仍开放。
- resident加权posting、base+delta语义oracle、可复用RRF、raw posting page codec、term/document分页目录、完整四文件buffered builder、父池查询/overlay内存、通用typed SPI/runtime治理、buffered/range Provider、完整语义scrub，以及Engine可选离线runtime/bootstrap、Provider注册、受父池治理的typed权威投影、FullArtifact后Ready构建发布、激活/同模型回滚、在线同步、重启追平和当前快照查询通道已实现。BM25/dense/sparse预融合生成有界图种子，graph proximity以独立rank进入最终四通道RRF；typed strict/best-effort模式使已激活sparse缺失不再静默。External build、真实模型全生命周期E2E、API/SDK explain/provenance尚未实现。
- 模型 session 当前为单实例互斥；批量调度、受限 session pool、并发公平性、native allocation 与进程 RSS 实测尚未完成。
- 当前没有英文/中文金标 Recall/MRR/nDCG、持久磁盘性能、长稳、原生 ARM64 或物理 HDD 证据。不得据此宣称中文质量提升、生产启用或完整 learned-sparse 已交付。
