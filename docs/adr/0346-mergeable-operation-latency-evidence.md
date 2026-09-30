# ADR 0346：可合并逐操作延迟证据与开发期最新控制格式

- 状态：Accepted；软件合同已实现并验证，production profile与真实介质/双原生长时认证仍开放
- 日期：2026-09-30
- 关联：ADR-0341～0345

## 背景与结论

现有单窗口收据和event v1.1只保存窗口总有效时间。最终报告不能从窗口总时长或结果摘要推导query、write、maintenance的
P50/P95/P99，因此ADR-0345正确地把逐操作延迟标记为不可用。只在报告命令中增加计时会丢失worker内部操作边界，也无法在重启后重算；
保存每个原始样本则会让控制面空间随操作数增长，并破坏单遍、常量内存报告。

本ADR选择固定精度、整数、可合并的三类对数直方图。worker在每个成功的逻辑操作边界使用单调时钟采样，receipt携带完整窗口直方图，
监督器验证样本数并原样投影到event，最终报告在authority扫描中逐桶checked merge。报告中的availability只能由已验证event推导，环境采集器
不能声明或提升它。

项目尚未发布正式版本，也不存在需要读取的正式旧控制根。本次把receipt升级为v1.1、event升级为v1.2、final report升级为v1.1，旧长度或
旧minor一律在任何状态变更前失败关闭；不维护双解码、迁移或混合链。新建run只能写最新格式。

## 操作分类

固定三类用于SLO聚合，不取代十二类coverage计数：

| 延迟类 | 对应成功逻辑操作 | 明确排除 |
| --- | --- | --- |
| `write` | `ingest`、未来的`memory_operation` | 同key内部重放不能另算一个样本 |
| `query` | current/retrieval合并后的`query`、`historical_query`、`graph_query` | oracle检查和报告扫描 |
| `maintenance` | `checkpoint`、`verify`、`backup`、`restore`、`index_operation`、`fault_recovery` | `process_restart`；其边界由窗口active与进程诊断覆盖 |

每个event的三类直方图count必须分别等于上述OperationCounts的checked和。某类期望为零时，其count/sum/min/max和全部桶必须全零；期望非零
时必须非空。这样后续profile不能执行操作却漏计延迟，也不能用一个操作填充多类。

Core Durable中的一个ingest样本覆盖首次提交、同key重放及响应oracle，避免把实现内部调用数冒充用户逻辑吞吐；query样本覆盖Database调用及
结果oracle；maintenance样本覆盖对应操作和紧随其后的完整性检查。Database open/close、资源采样和worker启动不混入逐操作分布。

## 直方图合同

新增独立`latency`模块，提供`OperationLatencyClass`、单类`LatencyHistogram`和三类`OperationLatencySet`。算法固定为
`binary_significand_4_v1`：

- 输入单位为纳秒，零耗时规范化为1 ns；只接受`u64`；
- 64个二进制指数、每指数16个significand桶，共1,024桶；最大相对桶宽为62,500 ppm；
- 窗口桶计数为`u32`，受`max_window_operations <= 10,000,000`约束，不允许饱和；聚合桶为`u64`；
- 每类同时保存checked `count/sum_ns/minimum_ns/maximum_ns`；
- 编解码验证桶和等于count、首末非零桶与min/max映射一致、`count*min <= sum <= count*max`，以及零类的唯一编码；
- merge逐桶、count和sum全部checked；P50/P95/P99采用`ceil(count*p/100)`秩，返回命中桶的数学上界并以全局maximum截断；
- 不使用浮点、CPU特性、wall clock或迭代顺序相关状态，x86-64和ARM64必须产生相同编码和百分位。

62,500 ppm是可审计的确定误差上界，不把近似值描述为精确延迟。未来若需要更高精度，必须以新算法ID和新wire minor交付，不能静默改变桶映射。

## 模块与依赖

控制crate按以下方向拆分：

```text
latency.rs
  -> latency_wire.rs
  -> protocol.rs / event.rs
  -> protocol_wire.rs / wire.rs
  -> runner.rs
  -> report_aggregate.rs
  -> report_schema.rs / report_store.rs

worker_latency.rs
  -> worker.rs
```

- `latency`拥有分类、采样数合同、直方图验证/merge/percentile；不依赖文件系统或Database；
- `latency_wire`只负责三类固定小端编码，供receipt和event复用，避免复制offset算法；
- `worker_latency`封装`Instant`与成功后record，业务函数只选择操作类；
- runner只验证receipt并复制已验证直方图，不能重建或修饰样本；
- report accumulator在同一次event authority扫描中merge，保持O(3×1,024)内存；
- report schema只接收聚合结果，环境证据不再包含`operation_latency_status`。

所有新增文件必须低于3,000行，并保持safe Rust核心；不得把计时逻辑重新堆进`worker.rs`或`report_store.rs`。

## 固定wire

receipt和event都固定为13,312字节：

- 单类编码为32字节summary（count、sum、minimum、maximum）加1,024×4字节bucket；
- 三类按`query/write/maintenance`固定顺序，共12,384字节；
- receipt沿用128字节header，既有400字节payload后写直方图，其余reserved必须为零；版本为1.1，完整性domain升级；
- event沿用256字节header，既有384字节payload后写直方图，其余reserved必须为零；版本为1.2，完整性domain升级；
- request仍为512字节v1.0，因为它不携带结果证据。

公开`WINDOW_EVENT_BYTES`和既有`WINDOW_RECEIPT_BYTES`作为容量计算的唯一事实。profile、测试和控制预算不得再写死640或768；
`ControlLimits`必须使用最新常量重算最坏空间。长度、magic、major、minor、reserved、CRC、BLAKE3和语义任一不符均失败关闭。

13 KiB固定记录是有意的空间/可恢复性取舍：30天、5秒窗口约518,400条event，event原始上界约6.43 GiB；典型分钟级窗口更低。
最大event数与128 GiB控制根上限的组合由现有容量准入拒绝，不允许先运行再发现空间不足。本切片不引入可变长旁路或需要第二套崩溃协议的
sidecar。

## 最终报告v1.1

`TimingEvidence`以`operation_latency`替换调用方给出的status，包含算法、误差上界，以及query/write/maintenance三个可选
`DistributionEvidence`。某类全run期望样本为零时为`null`；否则必须存在且count与最终十二类操作聚合的分类和完全一致。

报告解码重新验证三类count、min/max/sum/百分位顺序和算法ID。`OperationLatencyMissing`不再由最新run产生并从当前blocker集合删除；
production仍会被profile未完成、物理介质/I/O、构建、架构或时长等独立事实阻断。旧report v1.0不迁移、不覆盖，读取时明确拒绝未知minor。

## 性能与故障语义

- 每个逻辑操作只增加两次单调时钟读取和一次O(1)桶更新；不分配、不加锁；
- 每窗口只在receipt/event编码时顺序遍历固定桶，最终报告每event顺序merge固定桶；
- 失败操作不会产生成功event，诊断链继续记录失败attempt；不能将失败前已采样的局部直方图提交；
- 收据丢失重放会重新执行同一逻辑窗口，但只有最终成功attempt的event进入分布，和现有coverage语义一致；
- 直方图损坏、count不符、整数溢出、旧wire、stdout过短/过长均在event发布前拒绝；
- final report封存后仍在Database I/O前拒绝worker，协议升级不改变封存边界。

## 实施顺序

1. 交付直方图领域类型、独立oracle/property测试及共享wire codec；
2. 升级receipt/event格式、容量常量、严格编解码与corruption矩阵；
3. 接入runner投影和authority单遍merge，升级final report schema并删除环境availability声明；
4. 用独立worker计时适配器覆盖Core Durable全部逻辑操作；
5. 扩展三窗口、收据丢失重放、report幂等及封存拒写进程E2E；
6. 运行全workspace测试、strict Clippy、production build、正式文档、文件规模和固定GCC 14.2.0 ARM64交叉门禁；
7. 在workspace持久ext4记录软件流程结果；Virtual Disk仍不得关闭物理HDD门禁。

## 验收门禁

- 边界值和随机样本的bucket、merge、count/sum/min/max、P50/P95/P99与独立排序oracle满足声明的上界；
- 三类零/非零、最大窗口操作数、u32/u64溢出、错类count、首末桶、reserved、CRC/BLAKE3及旧minor全部有负向测试；
- process executor精确接收13,312字节，短、长、截断和后代pipe行为保持失败关闭与常量内存；
- 三窗口E2E报告三类分布，样本数与实际Core Durable逻辑操作完全一致；丢失收据只计最终成功attempt；
- final report二次执行字节/摘要幂等，sealed run/worker仍被拒绝；
- 所有源码低于3,000行，全量门禁和ARM64交叉检查通过。

## 不采用

- 不用窗口总时长、均值或每窗口P95拼接全局P95；这些量不可合并；
- 不保存全量逐操作样本；空间随业务量增长且报告不再常量内存；
- 不使用浮点DDSketch/t-digest作为首版authority；跨架构舍入和merge次序会扩大验证面；
- 不让环境采集器或CLI声明latency available；availability必须来自已验证event；
- 不兼容未发布的旧receipt/event/report；双格式链会增加恢复、容量和封存复杂度而没有用户数据收益。

## 实施结果

`latency`、`latency_wire`和`worker_latency`已按本文依赖方向交付；receipt v1.1、event v1.2和report v1.1成为开发期唯一格式。
三类样本从worker成功逻辑操作进入receipt，经runner不变投影到event，再由最终报告同一次authority扫描逐桶merge；环境输入不再能声明
availability。控制容量统一引用公开wire常量。

控制crate 51项普通测试和1项显式性能测试、Process executor 14项测试、根命令8项普通测试和1项显式性能测试，以及两个真实多进程E2E通过。确定性随机样本与独立排序oracle验证
merge/百分位误差；旧minor/长度、不可达桶、错类count、摘要损坏均失败关闭。三窗口报告得到query=9、write=6、maintenance=8，收据
丢失重放的封存报告只计最终成功attempt的3/2/2个样本。

production CPU profile的30×100,000次空操作记录P95为36 ns/op；workspace持久ext4上的30次13,312字节event耐久发布P50/P95/P99为
50.425901/75.626203/117.263203 ms。设备为`ROTA=1 Virtual Disk`，不关闭物理介质门禁。完整命令、报告摘要与剩余边界见
[逐操作延迟验证记录](../SOAK_OPERATION_LATENCY_VERIFICATION.md)。
