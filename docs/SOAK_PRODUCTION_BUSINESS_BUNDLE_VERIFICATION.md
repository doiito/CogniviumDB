# Production Complete 业务 Bundle 验证记录

日期：2026-10-01

状态：ADR-0350 实施顺序第3步完成、第4步部分完成；完整 profile 仍为 Partial

实现提交：

- `d6bbff8 refactor: split soak worker workloads`
- `2f1bf83 feat: execute deterministic production business bundles`
- `be5cc26 feat: verify production memory and graph retrieval`

## 已关闭范围

- 原 `worker.rs` 的具体业务实现拆分到 `workload/knowledge.rs`、`resources.rs`、`memory.rs`、`retrieval.rs`、
  `graph.rs` 与 `maintenance.rs`；worker 只负责打开、调度、head/收据收敛，所有新增文件远小于3,000行；
- Provenance 与 ExecutionReceipt 写请求新增可选显式ID；省略时保持原自动ID行为，Production Complete 始终使用
  `WindowProgram` 派生的domain-separated确定性ID；
- 首个 Production Complete 窗口的每个业务 ordinal 真实执行 Knowledge、Resource、ExternalProvenance、
  ExecutionReceipt，并对每个公开幂等接口执行同key重放；
- 每个 Memory ordinal 真实执行一个按窗口轮转 Episodic/Procedural/Reflective 的持久记录和一个 Working 到期记录；
  到期时间固定为耐久请求deadline后一毫秒，首次与重试payload一致且正常attempt内始终是未来时间；
- Memory 写入后以固定snapshot同时约束agent、kind、中文/拉丁文本和event-time，并对唯一authority记录形成typed oracle；
- Production Knowledge 使用tenant内共享图端点形成真实关系边；GraphRAG查询必须证明非零邻接访问、固定head、无降级和
  目标Claim存在；current、historical、hybrid strict retrieval继续走原模块；
- 默认首窗口4个业务bundle贡献16个确定性提交，2个Memory bundle贡献4个确定性提交，首次执行与整窗重放均精确停在
  head 20，完整数据库verify有效。

## 自动化证据

```text
cargo test --locked -p cognivium-resource-api
9 passed; 0 failed

cargo test --locked --bin cognivium-soak --all-features
18 passed; 0 failed; 1 ignored（显式持久性能测试）

cargo test --locked --lib --all-features
462 passed; 0 failed; 5 ignored（显式持久性能测试）

cargo test --locked --test soak_product_process --all-features -- --test-threads=1
3 passed; 0 failed

cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
PASS（业务bundle提交）；后续Memory/Graph增量再次通过bin all-features strict Clippy

cargo build --locked --profile production --bin cognivium-soak --all-features
PASS（2m 06s）

./scripts/check-architecture.sh
ARCHITECTURE PASS；src/engine/tests.rs = 3,000行

./scripts/check-arm64-cross.sh
ARM64 TOOLCHAIN PASS: aarch64-linux-musl GCC 14.2.0
```

Core Durable 的真实三窗口、收据丢失重放和未就绪profile在控制目录发布前失败关闭三项进程E2E全部保持通过。
本轮没有重新执行ADR-0349的660场矩阵；该矩阵已在基础提交`0ca9e56`后全量通过，本轮对Core路径的行为保持由进程E2E、
全库测试和相同fault-hook位置覆盖，后续打开完整profile前仍须执行新的完整业务故障矩阵。

## 尚未关闭

- 有界、原子、幂等的每租户TTL batch及其部分执行/进程退出恢复矩阵；
- learned-sparse真实模型通道、索引全provider轮转、graph analytics生成与分页读取；
- retention产品生命周期、容量拒绝、typed recovery minor、daemon credential轮换、backup环形回收；
- 完整profile真实多窗口E2E、长期物理介质、原生双架构、near-full/ENOSPC和硬件断电。

因此`production-complete@1.0`继续在控制目录发布前失败关闭，不得从本记录推断完整profile已经可执行或可认证。
