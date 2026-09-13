# ADR-0118：外排临时状态逐持久化边界故障认证

- 状态：Accepted，待实现验证后转为 Implemented
- 日期：2026-09-13
- 关联：ADR-0115、ADR-0116、ADR-0117；HDD 最终设计第 13、14、17 节

## 决策目的

epoch-2 权威投影迁移把大量中间状态写入数据库同设备的私有 scratch。正常路径已经用固定
格式、CRC/digest、文件同步、目录同步和 owner marker 限定状态，但普通单元测试不能证明在
任一持久化边界收到 I/O 错误、Rust unwind 或进程立即退出后仍可安全重开。HDD 上较长的
归并和同步窗口使这一门禁不可省略。

本 ADR 为共通外排层定义编译期隔离的确定性故障合同。业务迁移复用同一层，不复制仅供测试
的故障状态机。正式构建不携带控制器、锁、分支或环境变量解析。

## 故障边界

故障点只放在可观察的持久化状态转换后，或破坏性删除前后；同名点允许用 occurrence 选择第
N 次命中。排序路径覆盖：

1. workspace 目录建立、scratch 根目录同步；
2. owner temporary 建立、完整写入、文件同步、原子改名、workspace 目录同步；
3. run 文件建立、完整格式写入、文件同步、完整性复读验证；
4. 旧 run 删除前与删除后。

启动 reconcile 路径覆盖每个已验证 workspace 删除前、删除后，以及 scratch 根目录同步后。
故障点不能插入 CRC、digest 或排序算法内部来伪造介质损坏；损坏测试继续由格式层字节变异
负责。故障点也不放入 `Drop`：析构必须 best-effort 且不得因测试控制器二次 panic。

## 注入与构建隔离

`cognivium-external-sort` 增加非默认 `fault-injection` feature，并仅在单元测试或该 feature 下
依赖共通 testkit。`ScratchRoot` 是整个 workspace 生命周期的 capability，因此控制器由它持有，
后续 sorter、merge 和 reconcile 自动继承，调用者不能给同一 workspace 混入多个控制器。

默认构建的 hook 是无字段类型，`hit` 编译为成功返回；公开的 arm/controller API 只在测试或
feature 构建存在。根包的同名 feature 显式透传，部署 feature 检查必须证明默认依赖图没有
testkit 和注入符号。

## 恢复不变量

- owner 安装前只允许空 workspace 或一个有界 owner temporary；owner 安装后才允许 run；
- 任意 partial/完整 run 都只属于带合法 owner 的私有 workspace，永不作为数据库可见提交；
- Error 返回和 unwind 后，析构尽力清理；即使清理未发生，下一次启动也先完整验证命名空间，
  再删除全部已验证 orphan；
- 先证后删不变量保持不变：存在未知文件、特殊文件、非法 marker、数量或内存超限时，一个
  workspace 也不能删除；
- reconcile 在删除后、根目录同步前退出时，重开可以看到“已删除”或“仍存在”中的任一种，
  两者再次 reconcile 后都必须收敛为空；
- 外排最终文件不是 durable authority。只有上层 `augment_history` 的原子 Manifest 发布成功，
  epoch-2 coverage 才可见。

## 验证矩阵

进程内矩阵对全部排序与 reconcile 故障点执行 Error 和 unwind，断言恰好命中、错误不被吞掉、
内存/容量 permit 归还、reconcile 可重复且相同 scratch 可重新排序。进程矩阵逐点执行立即退出，
父进程随后用无注入构建路径重开、reconcile、验证目录为空并完成一次确定性重试。

测试目录必须位于显式工作目录或配置的数据盘；不得用 `/tmp` 的结果声称 HDD 证据。该矩阵是
崩溃正确性证据，不是掉电持久性、物理坏扇区或 HDD 性能证据。物理盘仍需文件系统/挂载/盘型
记录、真实故障或等价断电设施，以及 ADR-0117 定义的 30 对性能样本。

## 硬门禁

1. 所有声明的 mutation/reconcile 点均证明 Error、unwind、exit，漏触发即测试失败；
2. 每次故障后 scratch 收敛为空，同根重试输出摘要与基线一致；
3. 未知或损坏 reserved workspace 继续 fail-closed，故障注入不得放宽验证；
4. 默认构建不含 testkit/控制器，生产 profile 保持 `panic=abort`；
5. 同一提交在 x86-64 与 ARM64 运行 correctness/process 矩阵，才可关闭双架构门禁；
6. 只有上层 epoch-2 进程退出矩阵也逐边界通过后，ADR-0117 的迁移故障门禁才可关闭。
