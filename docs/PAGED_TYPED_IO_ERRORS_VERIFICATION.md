# 分页类型化 I/O 错误验证记录

日期2026-10-10；[先行设计](adr/0460-paged-typed-io-error-boundaries.md)。专项
L1/L2通过，原慢尾及完整生产认证仍开放，execution_ready=false。

## 实现及反例

设计0596c33f；反例83512136；实现bb0662a4/e8403198，最终d2df93df仅整理
两个cfg(test)模块位置。生产变更限定六个std::io转换表达式，统一复用
common::io_errors::stable_io_error；不增加映射表、字符串解析或重试。

| 实际边界 | 未包装 I/O 的原 fallback |
|---|---|
| locator scratch writer | ARTIFACT_WRITE |
| data emitter / tree emitter | PAGED_RETENTION_STREAM_IO |
| locator scratch / data range / tree range reader | ARTIFACT_RANGE_IO |

六个新case各调用实际私有读写转换函数；共通故障fixture不扩展生产可见性。
Linux每处12类错误，writer同时覆盖零/三字节前缀，共108个故障子场景，
仍只计六个命名case。独立expected验证code/message/retryable逐字段保留；
包括IO_OPERATION_DEADLINE、IO_OPERATION_LIMIT、IO_ADMISSION_TIMEOUT、
DEVICE_CAPACITY_IO和不可重试corruption；外层TimedOut包装的corruption
仍不可重试。ENOSPC/EDQUOT、WouldBlock/TimedOut/WriteZero及权限/UnexpectedEof
分别分类，不把所有I/O均视为可重试。另验证成功写、短写前缀、一次失败
调用、data/tree失败后的原128字节计费/read receipt和候选预算不变。

旧实现六个实际反例全部失败：错误code变成fallback，message被字符串化，
retryable丢为false。反例终态exit101保留；不是只验证共通mapper而绕过边界。
修复后原scope expiry仍实际在first replay后等待原1秒到期，resident/external
均精确返回IO_OPERATION_DEADLINE/retryable，原debt、恢复、父收据及内存归零
断言保持。Engine测试验证retryable→Backpressure、永久错误→Corruption及
原DEADLINE_EXCEEDED映射；HTTP有限failure测试验证503、安全code、retryable、
内部message不暴露和response父费释放。分层注入测试不冒充真机磁盘ENOSPC。

## 候选与终态

证据目录（持久ext4，不是/tmp）：

- `target/verification/adr-0460.red.HMJsruYU`：handle46994，旧83512136，
  15:18:25 UTC预期六红审计exit0，子测试真实exit101。
- `target/verification/adr-0460.acceptance.g1udVWmq`：handle96797，e8403198，
  L1通过；15:22:23 UTC strict因items_after_test_module退出101。
- `target/verification/adr-0460.l2.RjicgT3t`：handle59312，d2df93df，修正strict
  及模块L2通过；15:27:28 UTC HTTP首进程受沙箱bind拒绝退出101。
  同目录resume.sh/handle50400仅续未完成阶段，15:38:27 UTC exit0。

没有覆盖原失败输出、修改产品期限/资源帽/默认harness并发或减少样本。
审批等待与观察时间不算产品耗时。候选/全部跟踪源码、runner、Cargo JSON、
程序摘要和gzip归档冻结并核验；无观察超时重启。两个模块顺序调整的完整
reuse-review.diff保留：Engine依赖以非cfg(test)构建，生产与root测试源码
未变，因此复用e8403198成功Cargo JSON所绑定程序；不冒充d2df93df重新编译。

| 实际程序 | SHA256 |
|---|---|
| paged lib / d2df93df | f0186d6554d68acdcfa961feb924468952269421c54e0d23289c8a295bbf1969 |
| Engine lib / e8403198 | 1a8121ba0a46d783b5185f7c58bb2349c8213b36fc090c15dea38b3e4aad3958 |
| 普通dev daemon / d2df93df | 310defe3637f924ed746413552d7c081536b73999d14f56f454ae2be4acdd930 |
| 普通dev MCP / 同批构建、未执行 | ded0176aad533c97d2b00b892279e6e8dbfc5a4c0626fefccce48e2c637fac18 |

product-build gate确认正常default features、opt0/debug assertions/overflow checks，
未带fault-injection/hdd-benchmark/fuzzing；真实服务不是all-features测试二进制。
postflight.py实际exit0核对源码/runner/程序/gzip、四模块完整inventory、唯一
结果/summary、明确ignored集合、原失败终态和closed进程清单；未重跑产品。

## 去重验收与成本

| 受影响范围 | passed / ignored | 实际harness wall |
|---|---|---|
| paged完整原默认并发 | 122 / 0 | 21.00秒 |
| Engine retention_runtime | 30 / 1 | 5.67秒 |
| Engine retention_control | 78 / 2 | 111.13秒 |
| HTTP retention，排除显式process模块 | 53 / 0 | 9.80秒 |
| common既有错误mapper | 1 / 0 | 见原stdout |
| governor stream_io直接产生方 | 17 / 0 | 0.30秒 |
| 普通daemon HTTP build / switch / scrub | 3 / 0 | 1.86 / 1.10 / 0.86秒 |

合计304不同case（8新/296相关）；L1六个反例/两个分类测试、scope及两项移动
重验已包含在L2，不能再相加。control的两个ignored是供父矩阵显式调用的
child入口，runtime一项是独立production性能基准；均不计作passed。父矩阵
实际33个Ready、66个switch/rollback独立exit/TERM/KILL场景已经被所属case
验证，不再加入304。closed inventory仍18，实际三条E2E有exact非skip结果
核验，其他15条不冒充本轮执行。

编译/guard wall：Engine测试43.043秒、最终paged测试4.037秒、普通服务
34.045秒；strict17.039秒、default13.037秒、原ARM64 cross15.037秒。
guard包含监控采样开销，不等于表中harness wall。Rust1.98.1/GCC14.2.0、
原交叉链、jobs2/incremental0、持久TMPDIR和每阶段8GiB容量保护；未专门
清盘/改main用户.gitignore/上云。

## 剩余边界

当前只纠正错误语义，不修改任何I/O/同步/格式/算法/依赖/性能默认值。
paged PSI avg10 before some/full3.47%/3.03%、after26.96%/26.62%，不等于原
0453约75%～80%环境。原30秒四表build与1秒scope本轮均通过仍不能关闭旧
并发慢尾根因。未做SIMD/io_uring性能裁决或新的性能认证。

SDK/MCP生产源码、公共协议及依赖未改，0455–0458相关专项按差异复用，不
重复全SDK。完整18进程/production/L3、独立公开catch-up/reclaim、双原生与
互换、物理HDD、真实near-full/断电、质量/RSS/P99/安全/fuzz/长稳仍开放。
Virtual Disk与ARM64交叉检查不替代真实介质/原生架构验收；未合主线/发布。
