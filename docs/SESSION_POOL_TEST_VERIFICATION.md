# 推理会话池状态化正确性测试验证

日期：2026-10-06。设计`5bc1ec59`（ADR-0370），实现`0d7b6c4e`；专项及完整组合软件重检通过，后续合并与非功能门禁另行验证。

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
- `combined-stages.log`：固定GCC ARM64交叉于04:48:53 UTC退出0；完整workspace于05:12:40 UTC退出101。
  主库485通过/1失败/5忽略（202.27秒），TTL全部11项及会话池修复均通过；唯一失败为
  `streaming_snapshot_survives_every_compaction_publication_error_and_panic`在继续分页时`DeadlineExceeded`。
  原10,000 ms查询期限不变，后续production、五语言SDK/C ABI与SDK/daemon/MCP E2E未执行。
  原期限同源码隔离复核1项通过（9.52秒，包含全部18个Error/panic场景），见`compaction-isolated.log`；
  该复核不替代默认并发完整组合，宿主竞争/期限耗用仍须独立排查，不把完整失败当作通过。
  分支真实模型重负载结束后，于05:32:48 UTC按相同冻结源码、默认并发和原期限重新启动完整workspace，
  日志为`recheck-stages.log`及`recheck-*.log`；后续production/SDK/C ABI/E2E仅在前序退出0后执行。
  重检于06:28:24 UTC完整退出0：主库486通过/0失败/5忽略（84.42秒），原compaction分页用例按原期限通过；
  660-case进程恢复矩阵13项全部通过（1357.96秒），其余workspace/all-target/all-feature目标也已执行结束。
  同一冻结源码的production全目标/全特性构建于07:25:59 UTC通过（57分35秒）；五语言SDK于07:27:00通过，
  C ABI于07:32:08通过；SDK/daemon/MCP E2E分别于07:32:10、07:32:19、07:32:20通过，整链最终退出0。

该受测源码不含ADR-0367/0368分支；随后合入的新组合须重新验证。新增原生推理遥测隐私问题另行阻断发布，
软件功能通过不是离线隐私认证，不回填或覆盖历史失败。
原生ARM64执行、物理HDD、ADR-0361重复时延、长稳和独立安全门禁保持开放。
