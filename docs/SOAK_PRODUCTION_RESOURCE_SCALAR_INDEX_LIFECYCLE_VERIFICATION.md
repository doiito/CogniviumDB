# Production Complete Resource Scalar轮转验证记录

日期：2026-10-05
范围：ADR-0356第五个索引槽的软件合同。

## 结论

设计提交`6bb55ce`、`28f4ede`、`034a885`、`347c598`与实现提交`99df03a`完成`resource-current`轮转的软件切片。
显式`ScalarV1`规范空配置、计划派生Resource字段、四种公开typed查询、Structural scrub、20窗口集成、五槽共15个已提交前缀、
原库重开和同窗backup/restore已经通过。完整Production Complete仍为`Partial`，剩余三个槽及专属故障、物理性能、双原生运行和
长稳门禁继续开放。

## 实现与集成证据

- 注册表绑定`builtin.scalar`、Resource domain、format 1.0及规范`{}`；
- Resource确定性写入`soak_window`、`soak_ordinal`、全库唯一`soak_commit_seq`和半开valid-time；转换/加法checked；
- 独立`resource_oracle.rs`通过公开`Database::query`检查snapshot、statistics source、generation、watermark、物理算子、
  候选/扫描上界、无降级及权威identity，输出纳入既有窗口摘要；
- 通用生命周期执行器对非持久provider要求无artifact、`Structural`且file/page/byte为0，对持久provider继续要求`FullArtifact`；
- Scalar finish冻结构建base snapshot；catalog提供consistency-aware推进API及目标generation显式推进，在线和WAL恢复共用合同；
- 首次stale trigger保持稳定；Resource轮换后图分析catalog watermark仍为364、runtime为455、trigger为365，旧结果不被读取；
- registry、executor、oracle、rotation support和测试各自模块化，架构门禁核对源文件3,000行上限。

`production_twentieth_window_rotates_resource_scalar_reopens_and_restores`在仓库持久文件系统执行20个不可变窗口，逐窗精确head为：

`20, 44, 64, 91, 111, 135, 155, 182, 202, 226, 246, 273, 293, 317, 337, 364, 384, 408, 428, 455`

最终五槽active generation均为2。Resource base snapshot为452、delta为455；四个实际算子分别为`ExactIndexLookup`、
`RangeIndexLookup`、`PrefixIndexLookup`、`TemporalIndexLookup`。Resource scrub的entries非零，files/pages/bytes均为0。
backup以head 455打开为独立数据库，原库重开和恢复库再次执行五槽累计oracle及完整verify。独立已提交前缀矩阵覆盖五槽各自
build/activate/reclaim后重开，补齐计划后精确收敛。

## 已执行门禁

- Rust 1.98.1、原生GCC `/usr/local/gcc-14.2.0`执行全workspace/all-target/all-feature测试通过：主库468项通过、5项显式忽略，
  soak 28项通过、1项显式忽略，既有660场业务/下层持久边界进程矩阵零失败；
- Scalar provider 14项、index catalog 6项、Engine图分析回归3项及20窗口/15前缀专项通过；
- 全workspace/all-target/all-feature strict Clippy（`-D warnings`）与production优化构建通过；
- 架构/正式文档门禁通过，核对72个受保护HTTP handler及73个manifest的Rust版本；
- ARM64交叉检查使用`/base-devp/rust-builder-linux-musl-14.2.0`中的AArch64 musl GCC 14.2.0通过；
- 五语言SDK合同、边界、可复现制品和offline smoke通过；
- 真实production服务E2E、五语言SDK共享服务E2E及MCP重启E2E通过，`TMPDIR`指向仓库`target/e2e-tmp`持久目录。

首次受限沙箱测试在六个HTTP contract中因禁止loopback socket返回`PermissionDenied`；相同完整命令获批在沙箱外重跑后通过。
显式忽略的性能/双原生测试仍需单独运行，不计作通过。

## 开放门禁

- Memory分页全文、Memory temporal和真实learned-sparse三个槽，以及图分析周期重建；
- Resource专属WAL/publication不确定性、独立exit/TERM/KILL、并发reader和重建竞争矩阵；
- Scalar大规模entries/RSS、build/query/scrub/reclaim延迟和长期内存碎片报告；
- 物理HDD/NVMe cold/warm、前台干扰、near-full/ENOSPC及硬件断电；
- 原生x86-64/ARM64完整轮转及24h、7d、30d真实长稳。

持久虚拟盘功能测试与ARM64交叉检查的证据范围不包含物理HDD性能或原生ARM64运行；660场通用回归矩阵也不替代第五槽专属故障矩阵。
