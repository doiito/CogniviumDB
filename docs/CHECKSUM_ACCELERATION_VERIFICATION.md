# CRC硬件加速验证记录

- 日期：2026-09-12
- 设计：[ADR-0048](adr/0048-hdd-profile-and-checksum-codec-kernels.md)、[ADR-0031](adr/0031-cross-architecture-performance-and-io-acceleration.md)
- 报告：[2026-09-12-crc-kernels-current.json](performance-reports/2026-09-12-crc-kernels-current.json)
- 状态：当前x86-64 CPU门禁通过；原生ARM64与物理HDD端到端开放

## 验证对象

生产格式继续固定CRC-32/ISO-HDLC。测试比较共通`auto` adapter、同一安全依赖的直接调用和独立portable slicing-by-8 authority；覆盖0、64、128、4 KiB、32 KiB、64 KiB和1 MiB，以及0/1/31三个非对齐offset。每个case预热后交替执行30组，全部结果同时与逐bit oracle和BLAKE3输入身份核对。

本机`auto`实际选择`x86_pclmulqdq`，启动自检通过且没有fallback。offset 0的平均相对变化如下；负数表示`auto`更快：

| payload | auto相对portable平均变化 | 95%区间 |
|---:|---:|---:|
| 64 B | -53.34% | -55.38%～-51.20% |
| 128 B | -80.61% | -81.49%～-79.38% |
| 4 KiB | -96.61% | -96.67%～-96.52% |
| 32 KiB | -96.84% | -96.88%～-96.79% |
| 64 KiB | -96.52% | -96.73%～-96.22% |
| 1 MiB | -96.81% | -96.84%～-96.77% |

0字节case的固定分派开销高于portable空循环，不代表非空存储页回退。`common auto`与直接安全依赖的差异用于观察adapter成本，不用于绕过共通策略；持久格式、WAL、Base/Run、恢复包和索引页均继续通过同一个adapter选择内核。

## 决策与边界

结果支持维持`auto`生产默认、`portable`兼容/差分门禁和`hardware`显式能力要求。没有收益理由新增产品`unsafe` intrinsic、全局`target-cpu=native`或改变CRC多项式。Raw页继续一次遍历同时验证相同的encoded/decoded声明；压缩页继续先验证encoded CRC、受限解压、再验证decoded CRC，不能为节省一次遍历合并两个故障域。

报告文件写在`/dev/sdd1`持久ext4，但计时输入是CPU resident bytes，没有WAL、fsync或设备读取。因此它只证明当前x86-64内核计算收益，不证明物理HDD吞吐、cold cache、混合维护、ARM64性能或端到端SLO。`io_uring`和Direct I/O属于I/O调度问题，也不能由本报告授权。
