# 全文外排归并宽度与共享父预算验证

日期：2026-10-06。设计`250e2ef8`（ADR-0371），实现`1037e4c4`；组件、后续图证明/末态清单增强后的真实模型八槽专项及持久投影容量门禁通过，合入后完整组合仍待验收。

## 修改前反例

持久日志根`target/verification/adr-0371/`；此前第八槽失败完整保留在ADR-0368目录。

- `before-plan.log`：未优化内核的两个新增测试均失败。普通与profiled路径最多一run时仍使用fan-in 16，
  peak均为1,141,261,376 bytes；4 GiB父池已预留3 GiB时无法准入。测试使用真实共享预算，但不分配原生模型。
- `before-rotation.log`：真实离线模型、正式4 GiB父预算、完整33窗口程序在第4窗口head 88复现。
  失败时parent used=3,222,267,226 / limit=4,294,967,296；index child used=611,098 / limit=2,147,483,648；
  external profile拒绝0、external build拒绝1，证明是已加载模型后全文构建的组合准入失败。
  失败现场`tmp/.tmpqhXIQe`保留；不是第32窗口的稀疏生命周期已经完成，也不是本地端口权限问题。

## 实现与资源收益边界

普通/profiled plan共享`run_bounded_policy`，在原policy校验后冻结
`min(policy fan-in, max(2, maximum runs))`。primary与auxiliary取较大上界；
同一有效宽度用于pass、scratch、内存和builder。大输入仍用原16路，不改变记录上限、run大小、
模型3 GiB预留、父4 GiB预算、页格式、同步与业务工作负载。

相同64 MiB record配置的一run计划peak从1,141,261,376降至272,744,704 bytes（减少76.10%）；
保留原final工作集上界及owner开销，父/子准入、一字节不足拒绝和释放守恒都有断言。
这是逻辑预留上界优化，不是实测RSS下降、吞吐改善或物理HDD认证。

## 当前验证

- 两个原失败回归已通过；新增五项覆盖空/一run、普通/profiled、共享父池、0～512与4,096/u32::MAX run边界、
  四个policy宽度、merge pass不增加、primary/auxiliary大输入不降宽度、非法policy不被修正成合法值。
- `components.log`于04:57:43 UTC退出0：分页全文46项单元（25.80秒）、外排故障矩阵1项（54.16秒）、
  metrics零值1项、index-runtime 14项均通过，共62项；4项显式性能/持久投影忽略，不计通过。
- 格式/架构/正式文档及全workspace/all-target/all-feature严格Clippy通过（1分02秒）。
  `acceptance-stages.log`于05:13:52 UTC退出101：真实Engine/HTTP分别通过（54.12/16.28秒），
  33窗口程序55.48秒后在Claim图CSR/CSC与expansion channel断言失败，现场`tmp/.tmp368Lxx`保留。
  已越过原第4窗口内存反例，但不能记为完整八槽通过；先补充有界诊断再设计图证明修复。
  后续ARM64交叉及production-profile默认20,000文档×四分布、双10,000文档并发的持久投影门禁未执行。
  当前存在未归属的非源码未跟踪文件`:memory:.ses`，未改动或删除；如果报告记录source_dirty=true，
  必须保留该事实，不能把它当作clean-tree发布/性能认证。
  主线完整组合在独立target运行；本分支不得复用其结果或修改其冻结源码。

所有构建使用Rust 1.98.1、GCC `/usr/local/gcc-14.2.0`及持久`/dev-data`；
ARM64交叉仍指定`/base-devp/rust-builder-linux-musl-14.2.0`，不代表原生ARM64执行。
合入后的完整组合production/SDK/ABI/E2E、真实模型质量/RSS、物理介质和长稳门禁保持开放。

## 后续图诊断

不改变任何断言的`5362d2ee`于05:19:38 UTC复现：第32窗口head 728、图期望/trace/runtime generation=2、
CSR/CSC、96次邻接访问、expanded=0，而text/vector/sparse candidates=1/32/32、sparse generation=2。
`graph-diagnostic.log`及`tmp/.tmpyLZJF3`保留。说明全文内存问题已不再阻止第八槽三提交收敛到728，
但整窗查询仍失败，不能记为33窗口/恢复前缀通过。ADR-0372随后按先行设计以`4494515e`实现
[完整集合饱和证明](SATURATED_GRAPH_PROOF_VERIFICATION.md)，真实Database 4项及严格Clippy通过；
新源码随后显式通过完整33窗口与三个恢复前缀（192.26秒）；4 GiB父池、3 GiB模型预留及原数据/候选预算不变。
证据在ADR-0372的`real-rotation.log`，不是回填原`1037e4c4`失败，也不替代production-profile持久投影或物理性能门禁。

## 当前源码持久容量复核

末态清单增强实现`5881d204`后，真实模型33窗口（185.69秒）和完整普通soak 49项（193.22秒，2忽略）再次通过。
随后`adr-0372/inventory-projection.log`记录production-profile持久投影于07:03:09 UTC退出0：1项通过（47.54秒），
默认HotPositions/UniqueTerms/MultilingualLong/DeleteNoop各20,000文档及双10,000文档并发，原120秒界限不变。
报告`adr-0372/projection.juvIZhU3/report.json`绑定`e97d7240`（仅文档续更，源码同`5881d204`）。
四类均形成3个final文件；前三类分别30/17/8个spill run，归并3/3/2轮，DeleteNoop输出0条仍完整发布。
前三类逻辑runtime峰值285,623,872 B，DeleteNoop为71,418,624 B；runtime/query/device预留全部最终归零，
scratch写入/回收调用守恒且无读取错误。并发设备峰值2,987,777,968 B覆盖计划交叠，2次准入/0拒绝后归零。
这是容量与守恒证明，不是RSS或延迟改进的A/B证据。持久ext4来自Virtual Disk，主机非独占，未测物理读完成或冷缓存。
保留未知`:memory:.ses`，source_dirty=true如实记录；不宣称clean-tree性能、原生ARM64或机械HDD认证。
