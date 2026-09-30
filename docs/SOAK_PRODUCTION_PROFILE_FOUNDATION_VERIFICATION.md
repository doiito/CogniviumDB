# Production Complete Profile 基础验证记录

日期：2026-10-01

状态：ADR-0350 第2步完成；完整业务执行仍为 Partial

实现提交：`0ca9e56 feat: add modular soak profile foundation`

## 验证范围

本轮只关闭“profile 构造/选择与确定性窗口程序”基础，不声称 `production-complete@1.0` 已可执行。已实现：

- 产品 profile registry 同时注册 `core-durable@1.0` 与 `production-complete@1.0`，复用底层不可替换
  `WorkloadRegistry` 校验持久 key；CLI selector、持久 key 与执行路由是三个分别复核的身份边界；
- workload CLI 数值改为 typed override，未指定值由所选 profile 提供；Core Durable 的旧默认 operation/period、tenant、维度和
  backup 数量保持不变；
- Production Complete 默认启用全部六类直接操作和八类周期操作，Smoke 默认最小窗口覆盖最长 cadence；非 Smoke 的
  `min_windows` 由 tier 时长和 window target checked 推导，十二类 coverage minima 全部非零；
- `WindowProgram` 在 Database 打开后的业务执行前，由 plan/workload/request/上一认证 head 纯函数生成 canonical mutation 序列，
  为每个动作冻结 domain-separated identity、idempotency key、tenant、来源 sequence 和精确 commit sequence；
- Core Durable worker 的打开 head、每条 ingest commit 和最终 head 已改为消费同一 `WindowProgram`，移除 worker 内第二份 head 公式；
- Production Complete 账本已经覆盖 Knowledge、Resource、Provenance、ExecutionReceipt、durable/expiring Memory、按 cadence
  回收的 TTL backlog，以及 index build/activate/reclaim 的精确提交序位；
- 完整 profile 的业务执行器、真实恢复证明与 retention 生命周期尚未安装时，`init` 在控制目录发布前稳定失败；supervisor/worker
  对任何未来或伪造的未就绪持久计划也重复执行同一门禁，不能产生成功 event。

## 功能与进程验证

专项单元测试：

```text
cargo test --locked --bin cognivium-soak --all-features
17 passed; 0 failed; 1 ignored
```

覆盖内容包括：注册表 key 唯一/canonical、Core Durable 默认 wire shape、Production Complete 全操作默认值、Core 精确 head、
Production TTL backlog 和 index 周期提交数，以及 profile/domain identity 分离。

真实产品进程测试：

```text
cargo test --locked --test soak_product_process --all-features -- --test-threads=1
3 passed; 0 failed
```

三窗口 Core Durable 仍保持 head `0→2→4→6`、backup/restore、最终报告和操作计数；业务提交后收据丢失仍以同一身份收敛。
新增负例证明 `production-complete` 在 `SoakStore::initialize` 前拒绝，控制目录不存在，不会留下看似有效但无法执行的 PLAN。

## 全量回归与构建门禁

```text
cargo test --locked --workspace --all-targets --all-features
PASS

cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
PASS

cargo build --locked --profile production --workspace --all-targets --all-features
PASS（58.50 s）

./scripts/check-formal-docs.sh
FORMAL REFERENCE PASS

./scripts/check-architecture.sh
ARCHITECTURE PASS

./scripts/check-arm64-cross.sh
ARM64 TOOLCHAIN PASS: aarch64-linux-musl GCC 14.2.0
```

全 workspace 回归包含 ADR-0349 的 13 组、660 场真实 supervisor/worker 故障恢复矩阵，本轮为 `13 passed`，耗时
`1192.57 s`。因此 Core Durable 的 Error、panic、独立 exit、TERM、KILL 恢复语义没有因注册表或 head 账本重构回退。

工具链为 Rust 1.98.1；ARM64 门禁使用 `/base-devp/rust-builder-linux-musl-14.2.0` 和 GCC 14.2.0，未误用
`/usr/local/gcc-14.2.0/bin/gcc` 作为 ARM64 编译器。所有新增生产 Rust 文件均小于 600 行，继续满足 3,000 行硬门禁。

## 尚未关闭

- Resource/Provenance/ExecutionReceipt 与 Memory/TTL 的真实 worker 执行和 typed oracle；
- 中文全文、向量、learned-sparse、GraphRAG、graph analytics 的完整查询轮转；
- index 全 provider 代际轮转与 retention 产品生命周期；
- typed planned recovery minor wire、容量 admission probe、daemon credential 轮换和并发干扰；
- backup 环形回收、24h/7d/30d、原生双架构、物理 HDD/NVMe、真实 near-full/ENOSPC 和硬件断电。

因此本记录只把 ADR-0350 从 `Planned` 推进到 `Partial`，不会使“长稳和升级”或整个 production profile 变为 Complete。
