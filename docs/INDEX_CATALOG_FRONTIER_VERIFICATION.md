# 索引目录存活代际推进验证

日期：2026-10-05。范围：ADR-0359的目录CPU/生命周期合同，不代表完整生产验收。

状态：独立组件、ARM64交叉检查及30对CPU基准通过；已由`909944f4`合入主线，当前完整引擎回归待验收。
设计提交`1c7f8727`，实现提交`079484d0`，引擎无用import清理提交`bfa74ac3`。

## 实现边界

- 独立frontier模块按Synchronous、DeltaAware、EventuallyConsistent维护存活generation key；与authority/active映射共用目录写锁。
- 只有Ready/Active/Retired进入集合；终态历史不再参与普通覆盖点推进；不改变WAL、artifact或provider SPI。
- `advance_replayable`在一个写锁内先跨桶校验、再更新，任一成员错误或watermark回退均不产生部分推进。
- publish/ready/fail/reclaim原子维护成员；activate/rollback在写入前复核目标及前代；注册和单索引枚举改为BTreeMap范围。
- Engine在线提交、生命周期准备和WAL恢复复用该入口；EventuallyConsistent派生结果不会被普通提交标成最新。
- 显式目录完整验证逐项检查deadline、双向membership和active映射；Engine完整verify接入较早的scrub/调用者deadline。
  完整验证可以遍历历史，但不进入每次commit的快速路径。

## 已取得的软件证据

固定Rust 1.98.1，原生GCC `/usr/local/gcc-14.2.0`。工作树位于持久ext4卷。

1. `cargo test --locked --offline -j 2 -p cognivium-index-catalog`：13项通过，1项性能测试显式忽略。
   包含12个seed×256步生命周期独立oracle，逐步对拍全部已有record的watermark、成员和active映射；
   4,096代回收历史、跨consistency all-or-error、18类非法操作的三种状态不变、六类目录损坏、前代损坏下
   activation/rollback无部分更新，以及空目录deadline拒绝。
2. 目录crate及全workspace/all-target/all-feature strict Clippy（`-D warnings`）通过。
3. 引擎all-feature库检查通过；首次检查发现旧import告警，已在`bfa74ac3`移除并由全workspace strict Clippy复核。
4. 架构门禁通过（每源文件不超过3,000行、依赖方向、安全核心、固定工具链及72个授权handler）；正式文档门禁通过。
5. `./scripts/check-arm64-cross.sh -j 2`完整workspace/all-target/all-feature检查退出0；使用
   `/base-devp/rust-builder-linux-musl-14.2.0` AArch64 musl GCC 14.2.0，不代表原生ARM64执行。
6. 合入后ADR-0358的35项soak测试通过，包含六槽25窗口、七槽29窗口、七槽21个已提交前缀恢复及backup/restore。
   这不替代当前合并代码的完整workspace和生产门禁。

## 性能实验（通过，限定目录CPU范围）

production优化构建，测试入口`frontier_bench::catalog_frontier_history_cpu_ab`，变量
`COGNIVIUM_CATALOG_FRONTIER_REPORT`指定持久目录中的create-new报告。执行绑定clean提交`079484d0`，日志位于
`target/verification/adr-0359/`，完整[原始报告](performance-reports/2026-10-05-index-catalog-frontier-cpu.json)已逐字节归档。
0、4,096、65,536个终态历史分别与固定八个replayable成员组合，另保留一个不推进的eventual成员。
每组30对，先后交替，两臂使用相同单调commit数量；每对计时外完整序列化对拍authority并核对两个派生映射。

旧参考复现两次加锁、四遍历史扫描；新路径直接调用正式API。wall/线程CPU及scheduler delay保留原始样本，所有门槛已在设计中
预先冻结。测试最终退出0，耗时1,235.87秒；三组均通过预设软件门槛，每组31次全量等价性检查通过。

| 终态历史 | 每臂每样本commit数 | 旧/新CPU P95（ns/commit） | 配对平均CPU变化 | 变化95%区间 |
| --- | --- | --- | --- | --- |
| 0 | 262,144 | 61.07 / 259.41 | +337.27% | +316.72%～+358.66% |
| 4,096 | 16,384 | 24,657.81 / 2,686.25 | -94.7525% | -95.3160%～-93.9400% |
| 65,536 | 16,384 | 2,732,832.85 / 1,464.81 | -99.9431% | -99.9450%～-99.9411% |

小目录存在真实回归：CPU/wall P95分别增加198.34/203.23 ns/commit，在预先冻结的1,000 ns绝对上限内；不把它描述为全面加速。
大目录新/旧P95 CPU比分别为0.10894和0.000536，wall比分别为0.11228和0.000544，均通过0.5上限，配对CPU变化上界亦通过-50%门槛。
三组frontier key下界均344字节，排除BTree节点、字符串备用容量、allocator及全进程RSS。宿主非独占，输入为CPU驻留，持久卷为
Virtual Disk上的ext4；本结果不代表数据库端到端吞吐、HDD随机I/O、并发前台尾延迟或原生ARM64性能。

## 尚未关闭

- 第七槽/目录优化首次完整workspace退出101（既有deadline测试前提）；ADR-0361管道修复后冻结于`c35f7e9d`，
  production构建、五语言SDK及三组E2E重新通过，完整workspace最终退出0（含660场既有Core故障矩阵）。
  组合软件回归已完成，但ADR-0361独立重复时延门禁仍失败，不能将单轮全量通过外推为长期性能通过；
- 原生x64/ARM64长期轮转、总目录/进程RSS、前台查询干扰和物理介质长稳。

该优化不读取或校验历史文件内容，不替代payload Hash、Merkle或完整artifact scrub；不能从CPU基准推断HDD性能。
