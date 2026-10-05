# Production Complete Memory时间与属性索引轮转验证

日期：2026-10-05。范围：ADR-0358第七槽的软件合同。

状态：实现、专项、production和三组E2E通过；首次完整workspace回归退出101，尚未关闭软件验收。
失败为既有Process Executor组合用例的100 ms前提与deadline优先合同冲突，实际WorkerTimeout但测试预期WorkerSpawn。
修复设计见ADR-0343的2026-10-05验证细化；首次日志保留在`workspace-test.log`，修复后必须完整重检，不把失败当作通过。
设计为ADR-0358（初版`3d881cb7`，细化`ae3f0764`），实现提交`52b1a5a8`；包含已合入的ADR-0359目录推进优化。

## 实现及正确性证据

- Memory temporal复用ScalarV1、规范空配置及Memory领域；删除没有使用者的通用Empty配置分支。
- `memory_query`拥有计划预算、请求骨架、generation/base/watermark绑定、完整记录及候选/authority边界；
  用FullText/Temporal/Historical显式枚举选择合同，全文和时间模块只负责各自的矩阵和后端证据。
- 时间矩阵包含kind+半开event范围、agent+kind+范围两个正例；错误tenant/agent/另一durable kind、右边界排除四个负例；
  一个固定durable commit的历史版本正例。各响应数量依次为`[1, 1, 0, 0, 0, 0, 1]`。
- 当前查询严格匹配temporal代际/覆盖点及有界index intersection；历史查询只能使用authority version scan且无当前索引字段。
- 无text请求允许trace报告全文索引身份，但不允许全文候选。矩阵前后整个分页全文I/O快照不变，查询内存归零；
  不能将代际字段存在冒充页读取。全文原有基座实际读取证据独立保留。
- 29窗口精确head为`20,44,64,91,111,135,155,182,202,226,246,273,293,317,337,364,384,408,428,455,475,499,519,546,566,590,610,637,657`。
- 第28窗口generation 2/base 634/delta 637，整窗即时重放不新增提交；第29窗口base保持634、delta推进657。
  旧基座和新增量分别查询，七槽均为generation 2；原库重开及独立backup/restore重复累计typed oracle与完整verify。
- 驻留时间索引必须无artifact、Structural scrub、entries非零且files/pages/bytes为零；恢复后的Memory全文旧基座仍有真实读取。
- 三提交恢复矩阵扩为七槽21个已提交前缀，Memory两槽使用真实计划写入；恢复后查询、目录/runtime及幂等均验证。
  该矩阵不是进程故障注入，不能替代索引专属故障矩阵。

共通验证负例覆盖错误generation/watermark、伪造路径/候选、预算、snapshot/effective time、权威完整对象、历史快照冒充，
并覆盖缺失witness、generation零、base/水位倒退、event上下界溢出。新模块和测试均小于3,000行。

## 已完成与待完成门禁

- Memory定向6项测试通过（36.89秒），包含第六槽25窗口与第七槽29窗口重开/备份恢复；
- 全部soak普通测试35项通过、1项显式忽略（225.58秒），包含七槽21前缀恢复；
- 架构、正式文档检查通过；
- 当前合并代码的全workspace/all-target/all-feature strict Clippy（`-D warnings`）通过；
- 引擎图分析3项、Memory 4项及verify/deadline 2项回归通过，覆盖普通提交目录/runtime一致性、stale trigger保持、WAL及备份恢复；
- 固定GCC ARM64交叉检查通过（51.35秒）；仅证明交叉检查，不代表原生ARM64运行；
- 五语言SDK合同、边界及可复现打包检查通过，最终`CLIENT SDK PASS`，进程退出0；
- production全目标/全特性构建通过（45分20秒），最终退出0；
- SDK/daemon/MCP三组真实进程E2E均通过，分别最终退出0；
- 首次完整workspace/all-target/all-feature回归退出101，失败为旧Process Executor的deadline/spawn测试前提；
  后续ADR-0361新增管道有界工作修复，冻结于`c35f7e9d`的重检现已全部结束：production构建44分33秒通过，
  五语言SDK合同/打包与SDK/daemon/MCP三组E2E通过，完整workspace最终退出0（主库468通过/5忽略、soak 35通过/1忽略），
  含660场既有Core故障矩阵。本槽与目录优化的组合软件回归已通过；ADR-0361独立重复时延门禁仍失败。

首次完整门禁启动于主线`0bbe2699`，该轮结束前保持源码冻结，包含`52b1a5a8`及已合入的目录优化。
失败终止后才进行ADR-0343测试前提细化与ADR-0361生产修复；修复验证见[管道有界工作验证](SOAK_PIPE_DRAIN_VERIFICATION.md)。

日志位于`target/verification/adr-0358/`。本机Rust 1.98.1、GCC `/usr/local/gcc-14.2.0`，ARM64使用
`/base-devp/rust-builder-linux-musl-14.2.0`的AArch64 musl GCC 14.2.0。功能数据和报告位于持久工作区，不使用tmpfs性能作为HDD证据。

## 开放门禁

learned-sparse第八槽、图分析周期重建、完整retention/fault/容量/daemon production profile；本槽独立性能/并发reader与TTL/重建
交错、近满盘/ENOSPC、硬件断电；物理HDD/NVMe、原生x64/ARM64互产互读及24h/7d/30d长稳。交叉检查不等于原生ARM64执行。
