# Storage 请求级读收据验证记录

- 日期：2026-09-14
- 设计：ADR-0160
- 状态：软件计量链路与并发隔离门禁完成；leaf-device物理读取、物理HDD与原生ARM64性能认证开放

## 已实现边界

`common/read_observer`提供request-owned、可克隆的饱和原子账户。不同observer互不共享，clone只共享同一
请求；收据分别报告resident、Storage→ByteSource请求，以及positioned backend三层工作量。backend为`None`
表示至少一个非resident source无法提供精确证明，`Some(0)`只表示已测得没有backend调用。

Columnar把同一observer贯穿range lower-bound cursor、point batch、membership filter、V2兼容整组读取、V3
authority metadata和延迟payload page reader。payload稍后批量物化时仍计入创建它的请求；全局reader累计指标
继续独立更新。LocalStorage range page返回Provider-neutral `StorageReadReceipt`，其中包含source/backend、lazy
metadata/payload、CRC和codec decode工作量；point options可以复用上层observer。Deletion schedule selector以同一
observer覆盖schedule范围页和随后固定snapshot上的Ledger点读，并只在成功页返回最终收据。

File source逐个汇总Device I/O governor分块后的共通positioned-read receipt，保留已发生的bytes、backend calls、
interrupt和short progress。Memory/resident与Delta路径报告backend已知零；默认自定义ByteSource报告unknown，不能
把缺失证据伪造成零。

## 自动化证据

- `cargo test --workspace --all-targets --all-features`通过；主库为203 passed、2 ignored，其他workspace suites均通过。
- 两个并发observer分别执行不同calls/bytes/error模式，最终账户逐字段精确且互不污染。
- File source在1 KiB governor分块下读取4 KiB，严格得到1个source request、4个backend call和4 KiB完成字节；
  越界失败在backend前返回，错误收据保持backend已知零。
- V3 observed lower-bound只读取候选组metadata和所选payload，未选择行不发生payload物化；自定义测试source的
  backend保持unknown。
- LocalStorage Base+Run+Delta范围页证明File backend、metadata、payload extent和CRC工作量非零；Delta-only页
  证明source calls与backend bytes均为零。文件point batch用独立observer证明metadata与payload完成字节和backend
  字节守恒。
- 既有MVCC、tombstone、旧snapshot、exclusive cursor、deadline、byte limit、corruption、recovery、HTTP/SDK及
  进程故障矩阵在全工作区回归中保持通过。

## 证据边界与后续门禁

本批没有改变持久格式、CRC/压缩算法、extent规划或默认I/O backend，也没有运行新的性能A/B。`backend.bytes`
是进程positioned-read完成量，页缓存命中时leaf device可以没有物理读取，因此字段不命名为physical bytes。
`${PERSISTENT_DIR}`虽为持久ext4，当前leaf仍报告Virtual Disk；不能把它写成物理HDD认证，也不使用`/tmp`/tmpfs结果裁决
存储性能。

发布前仍需在目标x86-64和ARM64原生机器完成格式/收据语义互换，并在指定物理HDD记录设备身份、cold/warm、
超page-cache数据集、前台与维护并发、P50/P95/P99、队列/await、可靠leaf-device物理I/O和长稳结果。在这些证据
通过前，不因本收据实现启用`io_uring`、Direct I/O、新SIMD或改变压缩默认值。
