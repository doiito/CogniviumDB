# Engine Typed Authority Scan 验证记录

- 日期：2026-09-15
- 对应设计：ADR-0170、ADR-0171
- 结论：首个无关系 Resource/Claim scan 纵向切片通过功能、历史语义、静态与全仓回归门禁；物理介质性能和双原生架构门禁仍开放。

## 已验证范围

1. snapshot 从自身 registry 生成 tenant 字段 selection，并以固定 Manifest/Base/Run/delta inventory 计算物理版本上界；Engine 不复制 schema digest。
2. Engine 只在无 relationship、没有其他 access path 且候选/authority/result/projector 同时内存上界可准入时选择本路径；storage I/O 前释放 state 与 index lock。
3. proof-eligible Base 执行 typed tenant 剪枝；unavailable source 和 snapshot 内 delta 保持完整补集；point resolve 后由当前 projector/predicate 复算。
4. 每个结果重新验证 authority envelope version、type/schema、commit、canonical physical key、tenant/id/system interval；历史查询从 observed head 读取并验证 closure。
5. valid/system time、deleted/status、全部 BoundPredicate、投影、稳定 order、skip/limit 与 count 继续由 Engine 权威执行。
6. 成功 trace 分开报告 typed statistics/value/header、physical/fallback/unique/winner、payload/projector/memory，以及 candidate、authority、closure 的 resident/source/backend 证据。delta point hit 计入 resident bytes，逻辑 closure lookup 不冒充物理 I/O。
7. 仅共享 metadata memory 预准入竞争允许从头回退；deadline、typed hard limit、identity、CRC、codec 和格式错误不回退。

## 执行证据

- `cargo test -p cognivium-storage-local typed_scan::tests --all-features`：通过。
- `cargo test --all-features engine::query_tests -- --nocapture`：7项通过，覆盖空集COUNT、Claim valid-time、跨租户、typed Base、历史更新/删除closure及既有索引/关系回归。
- `cargo test --workspace --all-features`：通过；包含全仓单元、集成、独立进程退出和故障注入矩阵。需要显式持久介质路径/新报告的性能测试保持ignored，没有被计作通过。
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`：通过。
- `./scripts/check-formal-docs.sh`：通过。
- `./scripts/check-architecture.sh`：通过；最大Rust文件2,821行，低于3,000行硬门禁。

## 未关闭门禁

- typed scan 分页 continuation 与大基数流式领域消费；当前一次性结果超过受治理上界时不选择该加速路径。
- index执行失败后的二级 typed 路由、失败/取消路径partial receipt、source-I/O byte级中断和独立服务进程E2E断言。
- 真实HDD cold/warm至少30对交替样本、受控cache、QD 1/2/4、maintenance干扰和磁盘满矩阵。
- 当前提交的原生x86-64与原生ARM64同语义/性能验证。交叉编译、tmpfs或虚拟磁盘结果不能关闭这些门禁。
- CRC32C、压缩、SIMD及异步I/O候选仍必须在上述真实介质与双架构矩阵中分别消融；portable同步路径继续作为规范authority。
