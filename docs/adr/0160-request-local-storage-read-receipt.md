# ADR-0160：并发隔离的 Storage Request-Local Read Receipt

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0066、0075、0124～0127、0158～0159

## 问题

现有`ByteSourceUsage`与Columnar lazy counters是进程/reader生命周期累计值。用请求前后差生成收据在单线程测试中
看似有效，但并发range、point、verify或维护会把其他请求的I/O计入当前请求，不能作为删除provider预算、HDD
选路或性能报告的可信证据。

Linux positioned read返回的bytes/syscall也不等于机械盘物理读取：页缓存命中仍可能完成`pread`但块设备读取为零。
因此不能把backend bytes命名为physical bytes，也不能把无法观测的自定义ByteSource填成0。

## 决策

### 1. 通用请求级观察能力

`common`提供可克隆、request-owned的`ReadOperationObserver`。它只包含原子计数器，clone共享同一请求账户，
不同observer完全隔离。snapshot返回不可变`ReadOperationReceipt`，字段分层为：

- resident calls/bytes：从已验证immutable内存slice服务，无backend syscall；
- source calls/requested/completed bytes/errors：Storage向ByteSource发出的完整范围请求；
- backend receipt：positioned backend calls/bytes/interrupts/short progress；
- backend measurement complete：所有非resident source是否都提供了精确backend receipt。

任何走默认自定义ByteSource adapter的非resident读取都会把backend标记为unknown；`Some(0)`只允许确实没有
backend调用的resident/Delta路径。observer计数饱和但绝不回绕；预算仍在I/O前由既有checked limit执行，receipt
不是事后预算替代品。

### 2. 贯穿延迟物化生命周期

Columnar range/point创建请求observer并传给每个Segment cursor。metadata extent读取时记录同一observer；
选中的lazy payload row把observer连同page reader一起持有，所以在上层稍后批量物化时仍归属原请求。全局reader
counter与request observer同时记录，保持已有监控兼容。

Storage API的range page直接返回receipt；point options可选携带observer，供同一高层操作把range和Ledger精确
点读合并到一个request账户。Provider fallback如果不能证明backend细节必须标记unknown，不能静默返回零。

### 3. File、Memory与物理设备边界

本地File ByteSource复用共通positioned read state machine的真实receipt，并包含DeviceIoGovernor拆分后的每个chunk；
Memory/resident source明确记录resident bytes且backend为已知零。短读、interrupt和失败保留已经发生的progress。

`ReadOperationReceipt`不含`physical_read_bytes`。真正leaf device物理I/O只能由可靠块设备/eBPF/cgroup计数器形成
另一个optional层；没有可靠来源时保持`None`。自动Deletion worker可以用source/backend层执行软件硬预算，但
物理HDD认证必须另取设备层证据。

## 模块边界

- `common/read_observer.rs`：格式中立observer与receipt；
- `storage-columnar/source.rs`：可观察ByteSource seam与resident/source计数；
- `storage-columnar/reader.rs`、`reader/point.rs`、`lazy.rs`：metadata/payload observer传播；
- `storage-delta/merge.rs`：range候选/MVCC/materialized工作量；
- `storage-api`与`storage-local`：Provider-neutral receipt和range/point组合；
- `deletion_ledger/selector.rs`：同一observer覆盖schedule range与Ledger point validation。

## 硬门禁

1. 两个并发observer的calls/bytes互不污染，全局counter仍等于两者及其他流量总和；
2. resident路径backend known-zero，自定义未观测backend为unknown，File路径精确保留short/interrupted progress；
3. early stop不记录下一payload group，tombstone/覆盖版本不记录payload materialization；
4. range与随后的Ledger point共享一个observer，receipt在成功页返回且错误路径不伪造success；
5. CRC/codec错误计入当前请求并保持fail-closed，不能因为计量异常降级读取；
6. observer不改变持久字节，x86-64/ARM64 receipt语义与查询结果一致；
7. 真实HDD性能仍必须在持久非tmpfs路径记录设备拓扑、cold/warm、并发和块设备物理I/O。

## 非目标

- 不把backend receipt冒充物理盘receipt；
- 不修改CRC、压缩、页格式、extent策略或默认I/O backend；
- 不因增加观察能力而启用SIMD、Direct I/O或`io_uring`。
