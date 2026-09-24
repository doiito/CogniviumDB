# Learned-sparse foundation 验证记录

日期：2026-09-24
状态：Partial

## 已实现边界

- `index-api::sparse` 定义与 lexical `Analyzer` 分离的 `SparseEmbeddingProducer`、document/query role、模型身份、shape/memory estimate、稀疏 entry/usage 和不可替换 registry。模型身份同时绑定 model、tokenizer、vocabulary BLAKE3；输出只接受严格递增、词表内、有限正权重，`nnz`、输入字节和 token usage 受限。
- `learned-sparse-model` 对预置只读 bundle 执行 schema、tensor contract、角色、单文件/总大小、规范文件名和摘要校验。Linux 以已打开目录为根、`NOFOLLOW` 打开普通文件，拒绝绝对/多级/`..` member 和 symlink；验证后保留文件句柄，读取时再次校验摘要，避免把路径名当作已验证内容。
- 同一 crate 以 safe Rust 实现 SPLADE++ 后处理：验证 `[token,vocabulary]` shape、0/1 attention mask 和全部有限 logits，计算 `log1p(relu(logit))`、token 轴 max pooling、按 ordinal 稳定提取，并在返回前执行 `nnz` 与候选预算门禁。30,522 vocabulary × 512 token 的 checked memory/shape 公式有固定测试。
- `learned-sparse-fastembed` 仅开启离线 user-defined model 与动态 runtime feature，不包含模型仓库/在线下载 feature。adapter 只接受已验证 bundle；固定 tensor 名/rank、token 和输入上限、线程数、模型物化上限，并在读取模型和创建 session 前预检/扣减逻辑 I/O budget、持有调用方共享父池的常驻 reservation。session 建立后还逐行验证 UTF-8 vocabulary 无重复，且每个行号与 tokenizer ordinal、模型声明的 vocabulary size 完全一致。
- ONNX Runtime 是显式供应链制品：Linux loader 用 `NOFOLLOW` 打开绝对路径，按上限流式读取并扣减 deadline/I/O budget，核对 BLAKE3 后通过 `/proc/self/fd/<fd>` 加载已验证 inode；同进程不同 runtime digest 或绕过该 adapter 的预初始化均失败关闭。
- 所有新增产品源码为 Rust，`#![forbid(unsafe_code)]`；生产请求路径不调用 Python、shell、远程模型 API，也不在首次请求下载模型。其他语言实现只可用于离线 oracle。

## 已执行证据

以下门禁在 Rust 1.98.1、本地 x86-64 环境通过：

```text
cargo test -p cognivium-index-api -p cognivium-learned-sparse-model -p cognivium-learned-sparse-fastembed --offline
cargo clippy -p cognivium-index-api -p cognivium-learned-sparse-model -p cognivium-learned-sparse-fastembed --all-targets --all-features --offline -- -D warnings
cargo test --workspace --all-targets --all-features --offline
cargo clippy --workspace --all-targets --all-features --offline -- -D warnings
cargo build --locked --workspace --profile production --all-targets --all-features --offline
./scripts/check-architecture.sh
./scripts/check-formal-docs.sh
```

覆盖 canonical identity、重复 registry、不匹配/重复/非有限稀疏项、SPLADE 数值 oracle、mask/shape/limit/budget、bundle 篡改、路径穿越、symlink、I/O budget、tensor contract、vocabulary/tokenizer ordinal 漂移与 checked memory 公式。新增依赖已锁入 `Cargo.lock`；在线模型下载不是依赖 feature。

工作区全目标测试以退出码 0 完成，包含 424 个 Engine 测试与 177 个 replication repair/进程故障矩阵；locked/offline production 全目标构建通过。`cargo audit --no-fetch` 未报告已知漏洞；依赖树仍有 `RUSTSEC-2024-0436` 的 build-time `paste` 不再维护警告，来自 tokenizer 的传递依赖。该警告不冒充漏洞，但在依赖升级或受控替换前保持供应链跟踪项。

## 尚未关闭

- 尚未用真实 SPLADE ONNX/tokenizer bundle 与签名 ONNX Runtime 运行推理 E2E；当前仅证明 adapter 可构建、供应链边界和后处理 oracle。
- fast runtime 内部后处理的输出还需与本项目 Rust oracle及非 Rust参考向量做真实模型逐项差分；deadline 只能在推理前后检查，ONNX 单次运行的协作式取消仍开放。
- 加权 resident/paged posting、base+delta、generation、scrub、备份恢复、Hybrid RRF、API/SDK 与 explain/provenance 尚未实现。
- 模型 session 当前为单实例互斥；批量调度、受限 session pool、并发公平性、native allocation 与进程 RSS 实测尚未完成。
- 当前没有英文/中文金标 Recall/MRR/nDCG、持久磁盘性能、长稳、原生 ARM64 或物理 HDD 证据。不得据此宣称中文质量提升、生产启用或完整 learned-sparse 已交付。
