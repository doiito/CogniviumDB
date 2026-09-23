# 查询失败部分工作收据验证记录

- 日期：2026-09-24
- 设计：[ADR-0273](adr/0273-query-failure-partial-receipt.md)
- 状态：本地实现与生产门禁通过；原生ARM64与物理HDD证据独立开放

## 已实现合同

`Database::query_with_receipt`在编译和规划完成后保留执行失败诊断；既有`Database::query`继续只返回原错误。
普通查询和分页首请求保持原HTTP status、code、retryable与message，仅在字符串`details.query_receipt_v1`
中附加不超过32 KiB的版本1紧凑JSON。校验、编译、授权、分页续页和源查询之外的页切片失败不伪造源执行收据。

失败收据绑定固定snapshot/valid-time及逻辑/物理计划摘要，记录失败stage、已完成页、失败页序号、扫描行、
被丢弃结果行、elapsed time和Typed Storage trace。它不包含query文本、参数、tenant、业务ID或capability；
失败不返回部分业务行，也不发布分页token。

底层`ReadOperationObserver`提供不可clone的RAII child scope。本地observer在任意`?`展开或正常Drop时恰好一次
合并到父请求，unknown backend保持unknown。Columnar typed statistics、value和authority metadata均走observed
变体；Local Typed Scan错误返回Validate/Candidate/Authority/Continuation phase及当前收据。只有首个Typed页在
任何来源工作、扫描和结果构造之前发生metadata admission失败时才允许resident fallback。

## 自动化证据

- child scope成功/提前错误/饱和/unknown传播及1000/800次并发隔离；
- 自定义非驻留source在单次请求完成5 bytes、2次backend call、1次interrupt和1次short progress后失败，
  Candidate range父observer逐字段保留证据；
- 300行历史Typed查询在首个存储页完成后触发scan budget失败：收据为`row_processing`、completed pages为1、
  scanned rows为2、discarded rows为1，authority来源工作非零且结果内存回到基线；
- HTTP普通查询与分页首请求返回相同版本收据，分页session/token均为零；无效Bearer的401 details为空；
- 请求校验失败的库入口没有执行收据；成功查询既有trace测试继续作为oracle。

## 2026-09-24本地门禁结果

- `cargo test --workspace --all-targets --all-features`：通过，覆盖库、HTTP、进程退出恢复、备份、复制及E2E测试；
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`：通过；
- `cargo build --profile production --workspace --all-targets --all-features`：通过；
- `cargo fmt --all -- --check`与`git diff --check`：通过；
- 正式文档、架构/API授权、Rust 1.98.1工具链、gate工具、Rust/Go/Java SDK与C ABI门禁：通过；
- 生产服务E2E与Rust/Go/Java共享持久服务SDK E2E：通过；
- 本机原生架构为x86-64；错误或缺失架构声明均被门禁拒绝；全部受检源文件不超过3,000行。

## 明确边界

本收据是有界诊断，不是可恢复执行日志、部分结果或continuation；计数表示失败前已观察工作，不证明未观察的
内核/socket/TLS/设备工作为零。普通非Typed执行路径当前只提供stage与计划身份，扫描/丢弃计数为unknown；
更细的index、relationship和resident authority阶段收据仍可按同一内部失败接口扩展。物理HDD故障注入、受控
cold-cache长稳和当前提交原生ARM64运行证据仍是独立开放门禁。
