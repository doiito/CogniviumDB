# Artifact 保留策略基础合同验证记录

- 日期：2026-09-14
- 设计：ADR-0134
- 验证架构：x86-64
- Rust：1.94.1
- 范围：类型合同、Provider SPI、内存 oracle 与兼容读取；不包含生产 worker

## 已实现边界

1. Artifact 增加可选绝对截止时间`retention_until`。新写入要求它与`retention_class`成对、截止时间为
   正数；`legal_hold`继续作为独立治理位。
2. 旧持久记录若只有`retention_class`，恢复专用校验仍允许读取，但该记录没有截止时间，不能成为执行
   候选。新API仍执行严格合同；`retention_until`单独存在始终拒绝。
3. 截止时间进入Resource标量字段和语义Shape输入，后续Provider不需要读取不透明JSON才能建立
   schedule。
4. 新`retention-api` crate定义独立descriptor、capability、format、generation、watermark、内存估算、
   candidate budget、稳定cursor、流式依赖sink、verify报告及合同校验。SPI不依赖Engine State。
5. 内存oracle从显式快照构建有序schedule与Artifact→Chunk、Artifact→Evidence→Claim反向关系，只用于
   差分/合同测试。它拒绝持久化能力声明，不具备production fallback资格。
6. 候选按`(retention_until, artifact_id)`严格排序并排除legal hold；依赖按类型及完整ID稳定排序。
   跨watermark、缺失父对象、重复对象、依赖/候选预算超限均失败关闭；历史Artifact版本绑定不会因
   current Artifact已更新而从依赖图消失。
7. Claim并发令牌使用其权威`system_from`，没有制造数据模型中不存在的数字版本。

## 自动验证

以下命令在本提交工作树执行成功：

~~~text
cargo test --locked --workspace --all-targets
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo build --locked --workspace --profile production
./scripts/check-formal-docs.sh
./scripts/check-architecture.sh
git diff --check
~~~

定向合同包含：旧JSON缺省、严格新写入、请求上限、同截止时间游标、tenant隔离、hold排除、反向依赖
联接、terminal Claim排除、依赖超限零输出、watermark错配零输出、sink错误传播、candidate budget以及
Artifact Evidence历史版本保留与非法watermark拒绝。完整workspace回归中主引擎168项通过，性能类
测试按其显式环境门禁
保持ignored，未被计为性能证据。

## 尚未完成，不能宣称生产闭环

- HDD分页generation、external build、base+delta追平、range reader、CRC/codec与deep scrub；
- retention runtime的父级内存、设备I/O、容量、failure isolation、readiness与metrics；
- 锁内authority复核以及Artifact/Chunk/Claim单事务WAL、Storage、statistics和批量索引delta；
- `resource.manage`、HTTP、OpenAPI、Rust SDK、C ABI、restart/backup/E2E故障矩阵；
- 物理擦除Deletion Ledger及WAL/PITR/snapshot/cache/index/backup逐副本证明；
- 原生ARM64验证、双架构格式互开与独占物理HDD的cold/warm 30样本性能认证。

本轮没有运行性能基准，没有采集物理HDD数据，也没有启用新的SIMD、Direct I/O或`io_uring`路径。
