# C ABI v1 验证记录

- 日期：2026-09-29
- 设计：[ADR-0077](adr/0077-versioned-client-sdk-and-c-abi.md)
- 实现：`crates/ffi`、`crates/ffi/include/cogniviumdb.h`
- 本地环境：Linux x86-64；仓库 `target/` 持久路径

## 边界与资源证明

ABI 只有 5 个导出 symbol。数据库对象由单调、不复用的非零 64-bit registry token 定位；执行在 registry 锁内克隆 `Arc` 后释放锁，close 与 execute 竞争只产生已开始调用完成或 `INVALID_HANDLE`。输出由 allocation registry 持有，调用方不能提供 allocator/capacity；token、pointer 或 length 被篡改会拒绝，复制旧结构后的第二次释放返回 `INVALID_BUFFER`。

配置输入上限 64 KiB，operation envelope 上限 16 MiB，JSON result 上限 64 MiB，并发复制输入与未释放输出分别以 256 MiB/512 MiB 全局 hard limit 准入；数据库 handle 与未释放 buffer 数量还分别限制为 4,096/65,536，避免小对象绕过字节预算耗尽 registry 元数据。结果使用有界 writer，不先构造第二份完整 JSON `Value`。资源拒绝返回 `RESOURCE_EXHAUSTED`；若恰因输出 registry 已满而无法保留错误 envelope，则状态仍为 `RESOURCE_EXHAUSTED`、输出为空。mutation 重试必须复用原始 idempotency key。

唯一允许出现 `unsafe` 的实现模块是 `ffi::abi`；architecture gate 扫描其余 FFI 模块，workspace Clippy 同时检查 `unsafe_op_in_unsafe_fn = deny`。所有导出入口使用 `catch_unwind`；unwind 构建转换为 `PANIC`，production profile 的 `panic=abort` 不允许 unwind 穿越 C 边界。

## 已执行证据

`./scripts/check-client-abi.sh` 在本地通过：

- 15 个 Rust 测试覆盖空/非法 pointer、未知 operation、invalid handle、1,000 个单调 handle、registry entry limit、buffer 篡改/复制释放、输入/结果/retained hard limit、真实 open/execute/close/reopen、并发 close/execute、双治理凭证合同，以及Memory feedback/consolidation的凭据派生主体、权限与body防伪造；
- 25 个 ABI v1.6 operation ID 均进入真实 Engine dispatch：query、ingest、GraphRAG、answer verification、Resource CRUD/search、Memory写读删/联合search/TTL维护/不可变feedback/显式consolidation、Artifact Retention逻辑回收、Deletion Ledger精确读、双人hold建立/解除、Outbox read/ack；minor尾部追加到6，原1～19数值不变；operation 18/19要求双token，20/21/24只接受单个initiator token且从`api_keys`派生tenant、subject、authority，22/23/25是无token读取；
- committed manifest 与 Rust 数值对拍；C11 与 C++17 header 在 `-Wall -Wextra -Wpedantic -Werror` 下通过；
- production `cdylib` 导出 symbol 与 allowlist 完全一致；C consumer 对 shared/static library 均完成写入、buffer 释放、防重复释放、close、reopen 和持久读回；
- AddressSanitizer/UndefinedBehaviorSanitizer consumer 通过。

本地沙箱处于 ptrace 环境，LeakSanitizer 自身无法启动，因此本地运行明确记录 `LSan=0`，不宣称泄漏扫描通过。x86-64 与原生 ARM64 CI 都设置 `COGNIVIUM_ABI_LEAK_SANITIZER=1` 并运行相同 shared/static/sanitizer 门禁；只有远端作业实际成功才关闭双架构证据。

## 未完成

Engine 尚无满足批次预算、取消和生命周期契约的稳定 cursor，因此没有伪造 Arrow C Stream。全部管理 operation、发布包签名、跨版本 consumer fixture、Valgrind 可用环境复核和长期 ABI soak 仍待实现，组合需求保持 `Partial`。
