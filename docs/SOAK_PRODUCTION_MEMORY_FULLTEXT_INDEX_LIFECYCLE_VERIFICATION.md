# Production Complete Memory分页全文轮转验证记录

日期：2026-10-05
范围：ADR-0357第六个索引槽的软件合同。
状态：实现、专项及完整软件回归通过；第六槽软件验收关闭，非功能/物理/双原生/长稳门禁仍开放。

## 实现与专项证据

设计提交`21c9f88`、`6cefda1`、`6cd7f68`，实现提交`04cb03c`。

- `MemoryWitness`由不可变mutation推导写入和查询的同一身份、kind、event time、content及source digest；转换与时间边界checked；
- 第六槽复用`builtin.bm25.paged`、三提交生命周期和FullArtifact scrub；模块化oracle通过公开Memory API验证完整权威记录；
- All/Any正例、缺失term、错误tenant/kind、排除时间范围及历史快照共七个typed响应加入窗口摘要；
- 当前响应绑定generation/watermark与index intersection，历史响应固定旧snapshot并证明authority version scan；
- 分页全文基座读取必须有data read/page verification增长，CRC与预算失败计数不增长，查询内存归零；
- 恢复后的量化向量查询额外使用首窗口计划身份锚，独立证明基座量化records/pages/bytes增长；
- 三类durable记录的共通apply尾部推进Synchronous和DeltaAware目录覆盖点，在线与WAL恢复相同；
  EventuallyConsistent图分析保留旧目录watermark和首次stale trigger，查询仍须通过runtime健康验证；
- restore回调累计执行向量基座、Resource四通道和Memory查询验证。

`production_memory_fulltext_rotates_base_overlay_reopens_and_restores`执行25个不可变窗口，精确head为：

`20, 44, 64, 91, 111, 135, 155, 182, 202, 226, 246, 273, 293, 317, 337, 364, 384, 408, 428, 455, 475, 499, 519, 546, 566`

第24窗口Memory全文generation 2/base snapshot 543/delta watermark 546；整窗即时重放保持head和代际不变。
第25窗口delta推进566，base仍543，旧基座与新增量分别查询；head 566的独立backup打开及原库重开再次通过六槽累计oracle、
Memory查询和完整verify。六槽共18个build/activate/reclaim已提交前缀均通过重开收敛；Memory前缀包含真实计划Memory写入。

引擎回归逐一检查Resource、Memory、Knowledge和Management普通在线写入后的目录/runtime一致性，并覆盖WAL重开、备份恢复及
图分析catalog watermark 3/runtime随head推进/首次trigger 4的保持。

## 验证进度

- 定向Memory witness/对抗响应/25窗口集成、六槽18前缀及全部既有soak测试通过；
- 三项Engine图分析回归通过，包括新增普通提交覆盖点回归；
- 全workspace/all-target/all-feature strict Clippy（`-D warnings`）通过；
- 全workspace/all-target/all-feature production优化构建以`-j 2`复核通过；
- 架构、正式文档门禁及GCC 14.2.0 ARM64交叉检查通过；
- 五语言SDK合同、边界和制品检查通过；真实production服务、五语言SDK共享服务及MCP重启E2E通过；
- 本轮workspace已完成主库468项通过/5项显式忽略、soak 32项通过/1项显式忽略；
- 完整workspace/all-target/all-feature测试最终退出0，日志为`target/verification/adr-0357/workspace-test.log`；
- 既有Core业务持久边界660-case矩阵所在进程测试13项全部通过（2,266.29秒），包括Error/panic/exit/SIGTERM/SIGKILL；这不替代Memory全文专属进程故障矩阵。

本机使用Rust 1.98.1、原生GCC `/usr/local/gcc-14.2.0`；交叉检查使用
`/base-devp/rust-builder-linux-musl-14.2.0`下AArch64 musl GCC。E2E的`TMPDIR`为仓库`target/e2e-tmp`。
首次SDK合同在受限沙箱中因loopback socket权限失败；相同范围在沙箱外通过。并行优化构建造成资源竞争后主动中断，
随后以受限并发完整复核成功；这不是性能认证数据。完整回归退出0后才关闭本次软件验收。

## 开放门禁

Memory temporal、learned-sparse两槽，图分析周期重建及完整production profile；Memory全文专属进程故障、并发reader/重建和
独立RSS/延迟分布；物理HDD/NVMe cold/warm、near-full/ENOSPC、硬件断电；原生x64/ARM64互产互读与24h/7d/30d真实长稳。
持久虚拟盘功能测试、已有通用故障矩阵及ARM64交叉编译分别只证明自身范围。
