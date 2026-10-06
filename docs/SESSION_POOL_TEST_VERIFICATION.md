# 推理会话池状态化正确性测试验证

日期：2026-10-06。设计`5bc1ec59`（ADR-0370），实现`0d7b6c4e`；专项通过，完整组合未通过。

## 实现与范围

队列准入的原有容量检查、checked ticket、入队与peak更新抽为同锁内私有函数；
生产Deadline、FIFO、Condvar、错误码、配额、线程和锁释放点不变，没有测试时钟或回调。
生产池与测试分文件，分别210行以内。队列满测试使用真实准入转换建立稳定状态，再调用实际acquire；
真实线程FIFO、原30 ms排队超时、等待者完成后才观察的回归、unwind归还、已过期零入队和ticket溢出分别覆盖。
不是提高时间门槛，也不把纯状态验证当作吞吐/尾延迟认证。

## 已取得证据

固定Rust 1.98.1、原生GCC `/usr/local/gcc-14.2.0`，数据和日志在持久
`target/verification/adr-0370/`。原权限失败和推理池失败留在ADR-0369目录，不覆盖。

- `adapter.log`：完整adapter默认并发14项通过。
- `pool-repeat-1.log`至`pool-repeat-30.log`：池8项默认并发连续30轮通过，240次执行，不计成240个唯一测试。
- 格式、架构/固定工具链和正式文档通过；全workspace/all-target/all-feature严格Clippy通过（44.39秒）。
- `combined-stages.log`：固定GCC ARM64交叉于04:48:53 UTC退出0；04:48:54 UTC开始默认并发完整workspace。
  后续production、五语言SDK/C ABI与SDK/daemon/MCP E2E尚未执行。完整workspace终态前不宣称组合通过。

本源码仍不含ADR-0367/0368分支；第八槽真实模型内存准入反例另行处理。
原生ARM64执行、物理HDD、ADR-0361重复时延、长稳和独立安全门禁保持开放。
