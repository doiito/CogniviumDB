# L3失败分层修复与隔离诊断验证

- 日期：2026-10-11
- 设计：[ADR-0483](adr/0483-l3-failure-separation-and-diagnosis.md)
- 输入：ADR-0482受测`98faa366a2a6b6a14641139d9d39b4620096166e`
- 结论：确定性设备测试夹具已修复；四项Retention失败隔离未复现，原L3失败未关闭

## 冻结程序隔离

隔离在任何源码修改前运行。runner位于持久ext4证据目录，SHA-256为
`ef0c16fa2c38c1967d78099d2bcb76db21b57bae9ddfbb9d9b6a8ba2f2fe4832`；它验证旧主库
测试程序SHA-256
`f3a5c4422aaa2f4be2d3cca8193688af9de4e421a06c129fb32b1ca158cd332e`，确认生产
源码相对冻结提交无差异，并要求启动时`I/O PSI full avg60 <= 5%`。实际从
13:31:19到13:34:12 UTC运行，预检值3.34%，终态0。

四个原失败项均以原程序、`--exact --nocapture`、默认测试线程参数和全新持久
目录各执行一次：

| 项 | 原失败位置 | wall | full avg60前→后 | 结果 |
|---|---|---:|---:|---:|
| 1 | batched Ready进程矩阵 | 22.038 s | 3.34%→9.91% | 1/1通过 |
| 2 | warm WAL故障矩阵 | 32.043 s | 9.91%→16.65% | 1/1通过 |
| 3 | public prepared进程矩阵 | 62.045 s | 16.65%→23.39% | 1/1通过 |
| 4 | native switch进程矩阵 | 57.045 s | 23.39%→21.42% | 1/1通过 |

没有修改产品deadline、pause期限、资源帽、矩阵长度或并发设置。每项capacity
guard均正常结束，最低可用空间均远高于8 GiB门槛。stage journal SHA-256为
`28f09678d29c0c2a479e6bef18eaba58b7ca8aed57364214021edf292809f1f5`；stdout/
stderr摘要见结构化证据。

单项通过只能证明四个问题没有在本次隔离执行中复现。测试自身持续提高I/O
PSI，因此既不能把0482失败简单归为一个环境阈值，也不能用隔离绿灯冲销默认
并发失败。下一生产设计必须先量化完整harness中的跨实例设备工作、同步次数、
排队和deadline消耗，再决定是生产I/O优化还是host级治理。

## 设备身份夹具修复

源码修改晚于上述冻结诊断。`src/device_io.rs`测试专用`PathResolver`仍通过
`metadata_operation`执行真实metadata admission，但只把tempdir的非空UTF-8
basename交给有界`DeviceIdentity`，并显式断言两个basename身份不同。没有截断
路径，也没有修改生产128字节边界、registry容量或错误类型。

在Rust/Cargo 1.98.1、`/usr/local/gcc-14.2.0` GCC 14.2.0、jobs=2及持久盘
TMPDIR/target下取得：

- 原失败精确用例：1通过、0失败、896过滤；
- `device_io::tests::`模块：7通过、0失败、890过滤；
- workspace、all-target、all-feature严格Clippy：退出0，用时52.98秒。

新主库测试程序SHA-256为
`e9c8f14935a867f08835f663d855b619152e2b7d2ee2e5718804c83586e3019f`。本修改是
test-only，未触发完整workspace测试、production、SDK、ABI、MCP或E2E；按回归
策略，这些门禁留到Retention并发问题形成新稳定候选后一次执行。

## 裁决

`fixture_fix_pass=true`，`retention_isolated_reproduction=false`，但
`software_l3_pass=false`、`execution_ready=false`。0482后续阶段仍为未执行，
默认仍为Durable；本记录不构成双原生、物理HDD、性能、安全或长稳认证。
