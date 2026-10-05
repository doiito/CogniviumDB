# ADR-0361：监督器管道读取的工作量上限与故障前提

日期：2026-10-05。状态：Implemented；组件通过，完整合并验证待完成。先设计，后实现及验证。

## 问题与范围

ADR-0343的固定buffer限制了resident memory，但`Read`循环只在EOF、WouldBlock或错误时返回。
持续可读的非阻塞pipe，以及连续EINTR，都可能使一轮drain没有工作量上限，推迟另一条pipe、
`try_wait`、deadline和TERM/KILL。非阻塞不等于有界工作。本项属于长稳监督器的生产正确性合同，
不是吞吐优化，也不把共享虚拟盘的结果解释为物理HDD性能。

第七槽首次完整workspace退出101源于旧100 ms spawn测试前提，拆分设计见ADR-0343。
随后sandbox组件运行另有耗时与stderr归类失败；native组件16项通过。上述结果不能证明持续输出风险
不存在，也不能仅据环境差异断言sandbox是唯一原因。原始日志全部保留。

## 设计

- `capture`内部共用一个非阻塞读取内核，每条pipe每轮至多8次`Read`调用，每次固定8 KiB；
  成功读取上限64 KiB。EINTR也消耗一次额度，不增加线程、堆buffer、时钟调用或公共配置。
- 内核区分Yield、EOF和读取错误。额度耗尽与WouldBlock只让出执行，不伪造EOF或丢弃已读数据；
  EOF和真实错误保持sticky。两条pipe依次获得独立额度后，监督器照常检查child与deadline。
- 首次发现stdout尾随或stderr越界即让出，尽快触发现有受控终止；之后的排空仍有每轮额度，
  不能因已经越界而永久停止排空。stdout固定收据、stderr限额前缀BLAKE3、实际观察字节与截断位语义不变。
- 同轮最多16次非阻塞读取、128 KiB输入处理；这是算法工作量上限，不承诺任意OS调度下的实时wall上限。
  此额度包含足够容纳当前13,312字节收据的空间；大量合法stderr可能承受poll节流，不能将其当数据通道。
- 保持既有poll、terminate/pipe grace、生产deadline、capture上限和裁决顺序：timeout、wait、exit、pipe、decode。
  不引入第二套格式、兼容reader或native特有算法；x86-64与ARM64使用相同安全Rust内核。

## 测试设计与模块边界

1. `capture/tests.rs`用可计数的Read替身验证持续可读、连续EINTR、额度恢复、首次越界提前让出、
   WouldBlock/EOF/error sticky、分片无损、前缀hash和观察计数；替身超过断言额度即panic，使旧无限循环
   能确定性失败而非让测试挂起。两种capture均覆盖，不使用sleep证明工作量。
2. 独立executor policy测试固定`ExitObservation`，严格验证exit 0加stderr越界或stdout短/长的ReceiptRead，
   以及signal/nonzero exit优先于同一pipe事实。既有“写越界后自然退出”进程夹具存在TERM与自然exit的竞态，
   不再用它推断唯一错误阶段，更不能把断言放宽为两个结果都可接受。
3. 真实进程用例让worker越界后保持存活，明确要求WorkerExit与signal；验证stderr前缀和实际字节。
   加入高频二进制输出及双pipe持续输出，要求现有1秒终止门槛，并保留请求耐久发布和实际进程组回收。
4. 活跃deadline用例在初始化之后签发500 ms请求，仍要求2秒内结束，且检查worker已写启动marker、
   忽略TERM后确实由KILL退出；启动前过期另由无sleep用例证明。不能把未spawn的timeout计作进程回收覆盖。
5. 测试按capture、policy和进程行为分模块，每文件不超过3,000行。组件重复native执行、strict Clippy、
   架构/正式文档及固定GCC ARM64交叉检查；然后在源码冻结的合并revision重跑production构建、SDK/E2E、
   完整workspace（含660场既有业务进程故障矩阵）。失败日志不覆盖，当前回归结果不得沿用旧提交。

## 非目标与开放门禁

不变更持久格式、公开API、租户查询或索引算法；本项没有物理HDD、原生ARM64、长稳认证结论。
第七槽验收、格式身份分支合并、第八槽learned-sparse及完整生产profile仍按各自证据推进。

## 2026-10-05 本机验证后的前提细化（实现前）

读取内核7项通过，但首次native默认并发为19通过/8失败，串行诊断为26通过/1失败。
串行唯一失败为500 ms deadline用例的启动marker缺失：请求耐久发布已消耗预算，合法timeout没有spawn。
这说明仅把100 ms改为500 ms仍不能保证活跃子进程前提；不得再用放大deadline或允许缺失marker解决。

- 将活跃TERM/KILL证明放入独立`process/tests.rs`，直接调用真实`run_worker`内核。目录与配置准备完毕后
  签发500 ms请求；shell不读取请求文件，该测试路径仅作为argv，不声称请求发布耐久性。仍严格要求启动marker、
  SIGKILL事实和2秒上限。其测试的是真实OS进程组，不是模拟时钟或mock child。
- 公共executor的deadline测试独立验证包含耐久发布在内的timeout合同，不再把它称为“必定spawn后回收”的证明；
  启动前过期、缺失worker和真实公开入口的overflow/E2E覆盖保留。
- 其他活请求夹具尽量把control root/executor初始化移至签发之前，避免把夹具初始化错误算作worker预算；
  不更改生产超时起点，不省略真实sync，不更改现有1秒/2秒行为门槛。
- 串行只是诊断，不替代默认并发重检；上述失败均保留，后续仍需重复通过与完整workspace结果。
