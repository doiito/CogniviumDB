# 分页保留索引格式基础验证记录

- 日期：2026-09-14
- 设计：ADR-0135
- 当前范围：四表key/value与独立data page codec
- 当前架构：x86-64；原生ARM64仍是开放硬门禁

## 已实现

- `retention-paged`为独立crate，format按`bytes/key/record/page`拆分，最大文件331行；
- schedule、chunk、evidence、claim四类完整键，排序segment使用NUL转义终止编码，时间使用固定大端
  符号位翻转编码；
- 四类record value使用版本化固定大端字段和有界length-prefixed UTF-8，不依赖宿主padding或`usize`；
- data page使用96-byte header、encoded payload、64-byte footer；header CRC、encoded CRC、decoded CRC和
  完整BLAKE3页摘要独立验证；
- 页codec通过共通PageCodecRegistry与受内存额度约束的session pool分派，Raw、LZ4 fast block、
  Zstandard level 1逐记录round-trip一致；
- 页编码前拒绝空页、零ordinal、混合table、重复/乱序键、record/decoded/encoded上限和算术溢出；
- 页解码在分配/codec调用前校验identity、保留位、计数、长度、header CRC、encoded CRC、footer和页摘要，
  解码后再验证decoded CRC、规范record与首末完整键locator。

固定golden vector覆盖schedule key、record value和Raw完整page BLAKE3；包含前缀、内嵌NUL、同tenant
deadline次序以及header/payload/footer逐层损坏拒绝。这些字节仍需在原生ARM64复跑并互开后才能关闭
跨架构门禁。

## 已执行门禁

~~~text
cargo test --locked -p cognivium-retention-paged
cargo clippy --locked -p cognivium-retention-paged --all-targets -- -D warnings
cargo test --locked --workspace --all-targets
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
./scripts/check-formal-docs.sh
./scripts/check-architecture.sh
git diff --check
~~~

## 尚未完成

- `.data`文件头、stream page emitter和跨页连续性；
- `.tree`精确B+tree、range reader、leaf链与full scrub；
- 四表generation、external build、ArtifactStore发布、父内存/I/O/容量治理；
- base+delta runtime、provider查询、Engine worker、API/SDK/C ABI、backup/restore/E2E；
- 持久盘功能profile、独占物理HDD性能与原生ARM64认证。

本记录没有运行性能基准，不能据此声称HDD性能改善。实现复用了现有CRC SIMD自检与codec runtime，
没有增加或默认启用新的SIMD、Direct I/O或`io_uring`后端。
