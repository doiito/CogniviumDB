# ADR 0348：长稳Authority状态发布故障与独立进程退出矩阵

- 状态：Implemented；10个边界的Error、panic与独立进程exit矩阵已完成
- 日期：2026-10-01
- 关联：ADR-0341、ADR-0347

## 背景

ADR-0347已经实现非权威双槽状态，但其最后一个软件恢复门禁仍开放：状态发布中的删除、目录同步、create-new、写入、文件同步、
回读和最终目录同步必须分别证明普通I/O错误、Rust unwind及独立进程退出后可恢复。只通过手工制造缺槽/坏槽，不能证明生产代码的每个
真实边界都可达，也不能证明故障发生在authority已提交而状态未完成的窗口时，打开路径不会丢失已提交事实。

本ADR只验证可丢弃状态的发布协议，不改变event/diagnostic authority、PLAN格式或最终认证语义。它不是硬件断电/缓存持久性证明。

## 决策

### 编译与依赖边界

`soak-certification`增加可选`fault-injection` feature及独立`authority_faults`模块。通用故障控制依赖只在crate测试或该feature启用时
存在；默认生产构建中的hook不保存controller且调用体为空。根workspace的既有`fault-injection` feature只负责向该crate转发。

测试入口限定为：

- `SoakStore::open_with_faults(root, controller)`，仅在crate测试或显式feature中导出；
- 独立`cognivium-soak-authority-probe`二进制，仅在根`fault-injection` feature中构建；
- feature关闭时不存在CLI参数、环境开关、全局变量或可从生产请求触发的故障路径。

不把controller加入PLAN、状态wire或任何持久文件，不让测试能力改变正常摘要。

### 十个精确边界

状态发布器把原来组合的写函数拆为仍然顺序执行的显式步骤，并在每一步成功后命中一次hook。双槽集合已被判定不可用时，重建前先覆盖：

1. `ResetSlotZeroRemoved`：slot 0已删除，或已证明原本不存在；
2. `ResetSlotOneRemoved`：slot 1已删除，或已证明原本不存在；
3. `ResetDirectorySynced`：清除不可用槽集合后的目录已同步。

随后每次新状态发布覆盖：

4. `TargetRemoved`：目标奇偶槽的旧文件已删除，或已证明原本不存在；
5. `RemovalDirectorySynced`：上述删除/不存在事实后的状态目录已同步；
6. `SlotCreated`：以0600、create-new创建目标槽，内容可能仍为空；
7. `SlotWritten`：固定1,024字节已完整写入，但尚未完成文件sync；
8. `SlotSynced`：目标槽文件sync成功；
9. `SlotReadbackVerified`：从路径重新读取、完整解码并与待发布状态逐字段相同；
10. `StateDirectorySynced`：包含新槽的目录最终sync成功。

hook只能位于成功动作之后，名称不能含糊表示“动作前或后”。状态发布继续发生在authority final安装、authority目录sync和pending删除
之后；任何hook错误/退出都不能撤销authority。

### Error与panic矩阵

crate内测试对10个边界分别执行`Error`和`Panic`，共20个case。所有case都先正常提交第一条
diagnostic，得到generation 0/1两个相邻且完整的状态槽。后7点再提交第二条diagnostic，使generation 2
必须真实删除已存在的slot 0，不用“目标原本不存在”退化fixture代替覆盖发布。前3点则同时损坏这两个
已有槽，迫使打开路径从包含一条diagnostic的authority完整扫描并重建：

- hook必须恰好触发，Error返回稳定`SOAK_IO`，panic必须被测试边界捕获；
- 后继发布case的`SoakStore`在进入状态发布前已经poison，原句柄不能继续提供聚合或写入；重建case在
  `open_with_faults`返回句柄前命中故障，因而不伪造不存在的句柄中毒断言；
- drop原句柄并重开后，恢复结果必须包含故障前已提交的全部diagnostic：重建case必须是`FullScan`，
  后继发布case只能是`TailReplay`或`UnchangedState`，不能因派生状态故障丢失事实；
- 完整`inspect`必须与恢复后的计数和终端摘要相同；
- 同一控制根随后能正常提交下一条diagnostic，证明锁、槽和状态发布器没有永久中毒。

测试同时断言authority文件仍为固定完整记录，未知状态成员不会被恢复路径删除。

### 独立进程退出矩阵

根集成测试为每个边界创建独立控制根，正常提交第一条diagnostic形成两个已有槽，再将controller设为
`Exit`。后7点在实际`SoakStore::append_diagnostic`第二条diagnostic的路径触发；前3点先同时损坏两个状态槽，并在
`SoakStore::open_with_faults`的重建路径触发。子进程必须以固定86退出；父进程不得复用子进程内存状态。父进程随后：

1. 以正常生产打开路径获取独占锁；
2. 验证diagnostic count、摘要和原始authority完整；
3. 执行完整只读`inspect`；
4. 在同一根继续发布下一条diagnostic并再次重开。

退出矩阵覆盖“损坏槽集合清理一半/全部”“仅旧槽”“空/部分新槽”“文件已同步但目录未同步”和“完整新槽”可见分支。进程退出测试
只代表exec后的用户态进程终止，不宣称模拟掉电、磁盘写缓存丢失或文件系统崩溃。

### 模块与文件上限

- `authority_faults.rs`只拥有枚举、controller别名和零成本hook；
- `authority_state_store.rs`只编排三个重建清理动作和七个后继发布动作，不包含测试fixture；
- crate单元矩阵保留在既有测试模块；根独立进程矩阵单独放置，探针只构造一条有界diagnostic；
- 所有生产文件继续低于3,000行，测试文件接近上限时必须先拆分，不能继续堆入单文件。

## 验收门禁

- 10×Error、10×panic、10×独立exit全部触发指定边界并恢复；
- 每个case恢复后的authority计数/摘要与完整`inspect`一致，同一根可继续写入并再次重开；
- 默认feature构建不链接测试控制依赖，探针无feature时不可构建；
- strict Clippy、全workspace all-target/all-feature测试、production build、正式文档、架构与固定GCC 14.2.0 ARM64交叉门禁通过；
- 更新ADR-0347专项验证与需求追踪，但不因此关闭物理HDD、原生双架构、near-full/ENOSPC或完整业务profile门禁。

## 实现与验证结果（2026-10-01）

- 实现提交`5d5c35a`将3个重建清理点和7个后继发布点接入真实状态发布器；组合写入已拆为create、write、file sync、
  readback验证和directory sync，动作顺序及原有持久强度不变。
- fixture先提交一条diagnostic形成generation 0/1双槽。后继矩阵提交第二条diagnostic并真实删除已有slot 0；重建矩阵同时
  损坏两个已有槽，从包含一条diagnostic的原始authority执行`FullScan`，没有用空authority或不存在目标槽弱化覆盖。
- crate矩阵完成10个Error和10个panic case：指定hook恰好触发，Error稳定返回`SOAK_IO`，panic被边界捕获；7个后继case
  的原句柄全部poison；恢复后的计数/终端摘要与完整`inspect`相同，并能在同一根继续提交和再次重开。
- 根集成矩阵完成10个独立进程`Exit(86)` case；父进程只通过正常生产打开路径恢复，逐个验证固定512字节diagnostic authority、
  完整`inspect`、继续提交及再次重开。该证据不等同于硬件断电。
- `fault-injection`关闭时，`cargo tree -e normal -p cognivium-soak-certification --no-default-features`不包含
  `cognivium-testkit`；探针由根feature的`required-features`隔离。控制crate结果为61 passed、0 failed、2 ignored显式性能入口。
- 全workspace all-target/all-feature strict Clippy与测试、production all-target/all-feature构建、正式文档、架构/3,000行及
  固定`/base-devp/rust-builder-linux-musl-14.2.0`中GCC 14.2.0的ARM64交叉门禁全部通过。

## 不采用

- 不用测试直接改文件代替真实发布边界hook；
- 不在生产CLI暴露fault参数，不从环境变量自动启用；
- 不在final authority安装前发布状态；
- 不把独立进程exit称为硬件power-cut；
- 不因状态文件可解码而跳过原始authority检查或最终报告扫描。
