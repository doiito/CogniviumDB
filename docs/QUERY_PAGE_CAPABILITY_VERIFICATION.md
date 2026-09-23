# 查询结果分页 Capability 验证记录

- 日期：2026-09-24
- 设计：[ADR-0272](adr/0272-bounded-query-page-capability.md)
- 状态：本地功能、集成与生产构建门禁通过

## 已验证合同

`POST /v1/query/pages`的首请求只执行一次既有原子查询，保留同一结果父池租约；后续页只切分已经完成
全局排序、关系、聚合、SKIP与LIMIT的不可变结果。设计阶段的对照测试明确发现内部authority
`ResourceId`顺序不同于业务逻辑ID顺序，因此实现没有公开或序列化存储候选continuation，也没有采用局部
排序伪分页。

自动化覆盖：

- 41条Resource、`SKIP 7 LIMIT 19`、page size 3的串页结果严格等于同快照原子查询；
- 显式倒序查询在page size 1下保持全局顺序；
- 同token重复及两线程并发重放返回相同行、相同收据和同一后继capability；
- 后继首次使用前，前驱可重放；后继使用后前驱稳定失效；
- tenant fence、畸形请求、绝对TTL、进程重启、session容量和页大小漂移失败关闭；
- 会话建立后的写入与checkpoint不改变snapshot或结果；
- HTTP响应声明精确`Content-Length`，继续使用query-wire父池；wire准入失败会回滚本次新token、session、
  源结果租约和页结果租约；
- Rust、Go与Java 8客户端均提供body-required、无需幂等键的query-page endpoint/operation helper。

## 资源与观测

源查询沿用全部查询预算和`query_result_memory`。会话持有原始`QueryResultLease`；每页clone先按Value槽与
递归JSON heap上界准入，再缩减至实际retained，并对完整响应进行既有保守编码上界对账。wire buffer仍由
独立`query_wire_memory`所有。metrics公开active sessions/tokens、issued sessions/tokens、replayed pages、
expired sessions与capacity rejections，不使用tenant、query或token标签。

服务CLI/环境变量覆盖最大会话数、最大页行数、绝对TTL和token输入长度，非法配置在数据库目录创建前拒绝。
OpenAPI严格声明首请求与续页请求的`oneOf`形状及400/401/408/409/503边界。

## 明确未证明

- 按业务逻辑键边执行边输出的常量内存查询；
- 跨进程或跨节点持久capability；
- socket/TLS/内核buffer资源；
- 物理HDD cold/warm性能、受控cache、维护干扰和长稳；
- 当前提交的原生ARM64执行证据。

存储typed continuation仍只用于一次查询内部的候选窗口前向读取。上述开放项不能由本协议的功能测试、
虚拟持久盘或交叉编译替代。

## 2026-09-24 本地门禁证据

- `cargo test --workspace --all-targets --all-features`：通过；条件忽略项仍仅限需要Linux ptrace权限的
  零写入syscall验证，以及需要固定旧版本writer制品的WAL兼容验证；
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`：通过；
- `cargo build --profile production --workspace --all-targets --all-features`：通过；
- 正式文档、架构/API授权、Rust 1.98.1工具链与客户端SDK门禁：通过；
- 65个受保护HTTP handler均声明读body前授权；53个manifest/CI/Docker工具链位置一致；
- Rust源码最大文件为`src/engine/tests.rs`的2,971行，未超过3,000行硬门禁；
- 与本项目无关的误输入未进入源码和文档。

本记录只证明上列本地范围；“明确未证明”中的物理HDD、原生ARM64和外部环境证据仍保持开放，未以本地
测试结果替代。
