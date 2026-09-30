# ADR 0349：Core Durable 业务持久边界故障恢复矩阵

- 状态：Complete（软件故障恢复矩阵）
- 日期：2026-10-01
- 关联：ADR-0341～0344、ADR-0348、ADR-0054、ADR-0105

## 背景

`core-durable@1.0` 已经证明完整窗口执行成功但收据丢失后，下一 attempt 能按稳定业务身份重放并收敛；
底层 WAL、Storage publication、checkpoint recovery pack、备份发布也分别拥有自己的故障矩阵。但产品 worker 尚未证明：

1. 在一个窗口只提交部分 ingest 后终止，重试不会重复逻辑对象或越过精确 head；
2. checkpoint、backup 或 restore 的任一持久边界中断后，同一耐久请求仍可恢复；
3. Error、panic、显式独立进程退出、SIGTERM 与 SIGKILL 五种故障事实都由同一个真实 worker 路径覆盖；
4. supervisor 只提交失败 diagnostic，绝不把不完整业务尝试当作成功 event；
5. backup/restore 的稳定代际不会被中途创建的半成品目录永久毒化。

最后一点是当前实现中的真实缺口。备份发布器以 Manifest 作为完成标记，但现有 worker 直接把发布器指向稳定
`window-*` 目录；进程在 Manifest 发布前退出会留下不完整目录，下一 attempt 看到目录存在后只会验证并失败。
不能通过“验证失败就删除稳定目录”修复，因为一个已经完整发布但暂时读取失败的最终代际不得被覆盖或删除。

## 决策

### 1. 业务边界与底层持久边界都必须覆盖

矩阵分为两层，二者缺一不可：

- 业务完成边界：`ingest_committed`、`checkpoint_completed`、`backup_completed`、`restore_completed`；
- 底层持久边界：
  - ingest 使用 WAL append 的完整持久点集合；
  - checkpoint 使用 Storage publication、recovery-pack publication 与 WAL retention anchor 的完整持久点集合；
  - backup 使用物理备份 publisher 的完整持久点集合；
  - restore 使用 verified-seed publisher 的相同完整持久点集合；
  - backup/restore 外层稳定代际状态机使用清理、构建、验证、no-replace rename、父目录 sync 和最终复核的完整点集合。

部分 ingest 至少覆盖本窗口第一个和最后一个 ingest 的完成边界。每个可重复底层点还要覆盖首个、中间和最后一个
有效 occurrence；不能只测试默认 occurrence 1 后声称覆盖多文件发布。

每个矩阵点必须覆盖：

- 可返回 Error；
- unwind panic；
- `_exit(86)` 等价的独立进程立即退出；
- 在精确点停驻后由外部发送 SIGTERM；
- 在精确点停驻后由外部发送 SIGKILL。

Error/panic 可以在 crate 级矩阵中执行；Exit/TERM/KILL 必须使用真正的独立 worker 进程。信号测试保存实际
`terminating_signal`，不得把普通非零退出码冒充信号。上述用户态模型不冒充硬件掉电、控制器断电或掉电写回顺序。

### 2. 测试控制面不得进入默认生产依赖图

新增独立 `worker_fault` 模块，只在 `cfg(test)` 或显式 `fault-injection` feature 下编译。它包含：

- typed fault domain、point、occurrence 与 action；
- 对现有底层 controller 的配置适配；
- 业务完成边界 hook；
- 信号测试使用的停驻 rendezvous。

内部 `worker` 子命令只在显式 feature 构建中增加隐藏参数。fault 配置不得进入 plan、workload、request、receipt、event、
环境变量或正式 JSON 输出；默认二进制不得解析这些参数，也不得链接 testkit。

停驻 action 在命中精确点时以 create-new 写入只含 PID、domain、point、occurrence 的有界 marker，sync 文件和父目录后
阻塞。测试父进程读回并核对 marker，再向该 PID 发送 SIGTERM 或 SIGKILL。marker 只用于测试同步，不是认证 authority。

### 3. backup/restore 使用可恢复的私有 staging 状态机

每个稳定代际 `window-<sequence>` 对应唯一私有 staging 名；同一 run 不使用随机名，重启后必须能定位同一残留。
状态机如下：

1. 若最终代际存在，先完整验证其 Manifest、head、文件数、字节数和来源身份；永不覆盖或删除最终代际；
2. 若最终代际不存在且 staging 不存在，在 staging 中运行既有 backup 或 verified seed；
3. 若 staging 已存在且完整验证通过，直接进入发布；
4. 若 staging 缺少有效完成 Manifest，只允许清理这个精确、确定性、产品自有的 staging 名；清理前有界遍历并拒绝
   symlink、特殊文件、深度/路径/成员数超限，清理后同步父目录；
5. staging 完整验证后，使用 Linux `renameat2(RENAME_NOREPLACE)` 发布最终目录；若目标竞争出现，验证既有最终代际，
   不覆盖；
6. rename 后同步父目录，再从最终路径重新完整验证，之后才返回业务完成证据。

staging 中的 publisher 已经同步自己的文件、子目录、根和父目录；外层 no-replace rename 与父目录 sync 单独形成稳定名称
发布边界。最终代际是唯一可被后续窗口、报告或人工检查消费的路径，staging 永不作为成功证据。

清理只作用于四根初始化时为空、由该 run 独占且由 runtime config 摘要绑定的 backup/restore 容器中的精确 staging 名。
本设计不把这些容器当作对敌意本地并发写者的 sandbox；检测到未知成员、symlink、特殊文件或越界形状时失败关闭并保留现场。

### 4. 重试与正确性 oracle

每个故障 case 的恢复 attempt 必须使用原耐久请求和相同业务身份，并同时证明：

- 失败 attempt 只增加一条连续 diagnostic，没有成功 event；
- 恢复 attempt 形成且只形成一个成功 event；
- Database head 精确等于窗口预期上界，重复 ingest 返回同一 observation/claim/commit；
- current、historical 与 Strict retrieval oracle 仍通过；
- checkpoint 后重开与 Full verify 通过；
- backup 和 restore 最终目录各只有一个稳定代际，无 staging 残留；
- backup 完整验证，restore 与来源 Manifest/文件数/字节数一致，并能独占及只读重开；
- 最终 receipt/event 的操作计数和逐操作延迟只统计成功 attempt，不混入失败 attempt；
- `inspect`、最终 `report` 与同根再次运行保持一致。

若故障发生在已完成持久事实之后，恢复允许观察旧或新物理布局，但逻辑 authority、head、业务对象和最终稳定代际必须唯一。

### 5. 模块边界

- `durable_generation`：通用的 staging 形状验证、受限清理、no-replace 目录发布、父目录 sync 和状态转换；
- `backup_restore`：只负责编排 backup/verified seed 的 typed operation 与最终语义复核；
- `worker_fault`：仅测试/显式 feature 的 controller 适配和 rendezvous；
- `worker`：在业务动作周围调用 typed hook，不解析字符串、不实现文件发布；
- `soak_business_fault_process`：独立进程矩阵、信号发送、恢复与产品级 oracle。

任何生产 Rust 文件继续保持 3,000 行以内；矩阵数据和进程驱动不得堆入 `worker.rs`。

## 实现与验证

实现提交 `8a842ea` 已按上述模块边界交付：

- 业务完成边界 5 个 case、下层首 occurrence 93 个 case、可重复边界中间/末次 34 个 case，全部分别覆盖
  Error、panic、独立 `Exit(86)`、SIGTERM 和 SIGKILL，共 660 个真实 supervisor/worker 进程恢复场景；
- 7 个外层代际点另以 Error/panic 覆盖 14 个模块级用例；真实进程矩阵同时覆盖这 7 个点；
- 故障 attempt 只形成 diagnostic，恢复 attempt 形成唯一成功 event，并复核 head、操作计数、backup/restore 摘要和
  staging 清理；
- 信号路径验证 PID 为 supervisor 直接子进程及进程组首领；错误 PID 负例与 RAII 回收路径通过；
- 默认 feature 的普通依赖图不包含 testkit，默认 worker help 不包含 fault 参数；
- strict Clippy、全 workspace/all-target/all-feature 测试、production 构建、架构/正式文档门禁以及固定 GCC 14.2.0
  的 ARM64 交叉门禁全部通过。

精确覆盖、命令和仍开放边界见[专项验证记录](../SOAK_BUSINESS_BOUNDARY_VERIFICATION.md)。

## 验收门禁

本 ADR 的软件故障恢复范围已经 Complete，但“长稳和升级”继续为 Partial。验收项如下：

1. staging 状态机的全部 Error/panic 与独立 Exit 恢复矩阵；
2. ingest/checkpoint/backup/restore 业务完成边界的 Error/panic/Exit/TERM/KILL；
3. 上述四类底层完整持久点集合的独立 Exit/TERM/KILL，及既有或新增 Error/panic 矩阵；
4. 信号 marker 的 create-new、身份、长度、sync、超时和错误 PID 负例；
5. 无 staging 残留、最终代际不覆盖、未知/恶意形状失败关闭；
6. 正常三窗口、收据丢失、最终报告和全部已有故障矩阵无回归；
7. strict Clippy、全 workspace/all-target/all-feature 测试、production build、正式文档与 3,000 行门禁；
8. 固定 Rust 1.98.1、GCC 14.2.0 的 ARM64 全 workspace/all-target/all-feature 交叉门禁；
9. 默认 feature 依赖图不链接 testkit，正式二进制不包含 fault 参数。

物理 HDD cold/warm/mixed、真实 ENOSPC、硬件断电、原生 x86-64/ARM64 长稳和 24h/7d/30d 仍是独立非功能门禁，
不能由本 ADR 的软件矩阵关闭。

## 不采用

- 不直接删除验证失败的最终 `window-*` 目录；
- 不用随机 staging 名把残留变成永久泄漏；
- 不以环境变量或可变请求正文携带 fault 配置；
- 不只复用组件单测而跳过真实 supervisor/worker 恢复；
- 不把 Exit、TERM、KILL 合并成一个“进程失败”断言；
- 不把用户态停驻加信号冒充硬件掉电。
