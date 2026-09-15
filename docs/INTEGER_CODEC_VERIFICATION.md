# 整数块编码验证记录

日期：2026-09-15  
实现提交：`c7d158524b197a51f2cf69d169fe72698d28ef3f`  
报告提交：`112e2fe5a95f4289adc6fc89b0f554bd5b2123f8`  
设计：[ADR-0187](adr/0187-extensible-integer-block-codec.md)

## 已实现边界

- 独立 `integer-codec` crate 提供版本化 registry/SPI、FOR-BitPack v1、128-value 独立块、Raw64 块回退、
  portable kernel 与明确的 Auto/Hardware policy；生产代码无 unsafe。
- 容器具有 header CRC、footer CRC、BLAKE3；每块具有 encoded 与 canonical decoded CRC。格式使用 checked
  offset/length、零 reserved/padding、严格目录覆盖和稳定错误。
- 完整解码验证强摘要及全部块；ordinal selection 只解码去重后的请求块，未请求块损坏不扩大在线故障域，
  full verify 仍能发现。
- typed column v1 保持可读；显式 `TypedIntegerEncoding::ForBitpack` 可写 v2 codec key，并保留 presence、
  ordered min/max、typed decoded CRC 和高熵列完整成本回退。默认是 `FixedWidth`。
- `scripts/check-architecture.sh` 把新 crate 纳入 unsafe 和 3,000 行门禁；最长新增实现文件 601 行。

## 正确性与架构结果

本地通过：

- integer codec 7 项正常测试与 1 项 opt-in 持久测试；
- storage-columnar 112 项正常测试、9 项 opt-in 性能测试和 2 项 CRC interchange 测试；
- 两 crate all-targets clippy `-D warnings`；
- x86_64-musl 两 crate交叉检查；
- ARM64-musl 两 crate交叉检查。构建机没有 ARM64 C sysroot，按依赖提供的 `no_neon` 构建开关完成纯
  Rust 格式/类型检查；这不是原生 ARM64 执行、NEON 认证或跨架构互换证明。

测试覆盖 0..=64 bit width、0/1/127/128/129/4096 值、常量、极值、高熵和 tail padding；另覆盖
selection block 去重、后部坏块隔离、full scrub、header/directory/truncation 变异、extension ID 隔离、
Hardware unavailable 失败关闭、typed null ordinal、v1/v2 回读和高熵 v1 回退。

## x86-64 持久块设备 A/B

原始报告：[2026-09-15-integer-codec-persistent-x86_64.json](performance-reports/2026-09-15-integer-codec-persistent-x86_64.json)

入口使用 `scripts/bench-integer-codec-hdd.sh`，同时拒绝 `/tmp`、`/dev/shm`、tmpfs、ramfs和覆盖已有
报告。每个 workload 是 32,768 个 u64，执行30对交替 Raw64/FOR 样本；CPU encode/decode消费完整
结果，持久阶段执行 create/truncate、write、`sync_all`、readback与逐字节 oracle。

| workload | Raw bytes | Codec bytes | bytes变化 | encode P95 Raw/Codec | decode P95 Raw/Codec | write+sync P95 Raw/Codec |
|---|---:|---:|---:|---:|---:|---:|
| constant | 262,144 | 10,364 | -96.05% | 65.5/624.6 µs | 87.7/580.6 µs | 72.008/40.631 ms |
| timestamp | 262,144 | 39,036 | -85.11% | 65.7/665.6 µs | 35.9/562.8 µs | 61.877/34.104 ms |
| adjacency | 262,144 | 39,036 | -85.11% | 63.1/601.8 µs | 61.3/573.6 µs | 38.465/34.595 ms |
| random32 | 262,144 | 141,436 | -46.05% | 77.6/761.0 µs | 66.1/724.3 µs | 49.605/61.708 ms |
| random64 | 262,144 | 272,508 | +3.95% | 59.5/728.9 µs | 68.6/526.5 µs | 34.113/42.878 ms |

该 portable candidate 的 paired mean encode 回归为 +988%～+1,252%，decode 为 +761%～+2,489%；
显著超过 ADR 的 CPU 门槛。全部 write+sync 95% 区间跨零，不能证明稳定 I/O 收益。独立容器的
random64 增加3.95%，而 typed adapter 会按完整成本保持 v1，故生产
高熵列不承担该膨胀。

mount 为 `/dev/sdd1` ext4，leaf `sdd` 报告 ROTA=1、512-byte logical block，但型号是 `Virtual Disk`、
主机非独占。观测窗口 leaf 写入130,272 sectors（66,699,264 bytes）、901次完成写；进程 write_bytes
增加54,681,600，证明写入抵达持久块设备统计层。leaf读取为0，readback是页缓存命中，不能当作HDD冷读。
设备统计覆盖共享宿主整个窗口，不按单样本归因。

## 裁决

FOR-BitPack 的格式、扩展边界、正确性和持久写证据成立，但 portable CPU 与真实物理 HDD/ARM64 门禁
未关闭。因此：

- `TypedIntegerEncoding::FixedWidth` 保持默认；
- `ForBitpack` 仅显式选择，且完整制品节省不足 `max(64 bytes, Raw/16)` 时确定性回退v1；
- `Auto` 报告 `portable_scalar` 与 `validated_simd_kernel_unavailable`；显式 Hardware 返回
  `INTEGER_HARDWARE_UNAVAILABLE`；
- 不启用 SIMD、外层 adaptive codec、Direct I/O 或 `io_uring`。

下一门禁是分别实现并审计 x86-64 与 ARM64 的安全 SIMD kernel，在两种原生机器做格式互换、全部
bit-width、自检和CPU消融；随后在独占物理HDD执行 cold/warm/mixed、QD 1/2/4、超缓存、查询与维护
干扰。只有 CPU 与端到端P95/P99同时通过，才能提议改变默认。
