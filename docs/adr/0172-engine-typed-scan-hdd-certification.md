# ADR-0172：Engine Typed Authority Scan 的 HDD 认证与加速裁决

- 状态：Implemented harness；物理 HDD 与双原生性能认证保持开放
- 日期：2026-09-15
- 关联：ADR-0031、0048、0065、0066、0078、0122、0127、0164、0165～0171

## 问题与目标

Engine 已能在 Resource/Claim 权威扫描中，以固定 MVCC snapshot 对 typed tenant column 做候选
筛选，再由权威行和历史 closure 复核可见性。组件测试证明结果正确，却不能回答真实 HDD 上的
净收益：候选列、authority point batch 和 closure 可能来自不同文件；页缓存可能掩盖全部物理
读取；压缩降低传输量的同时增加 CPU；CRC 硬件路径的微基准收益也不等于查询 P95/P99 收益。

本决策先建立 Engine 级、默认 ignored 的持久介质认证工具。它必须把 typed 路径与原有权威扫描
在同一数据、snapshot、projection 和结果摘要上交替对拍，并同时保存 logical、backend、进程和
叶块设备四层证据。工具可以筛选 Raw、LZ4 fast、Zstandard level 1、portable/auto/hardware CRC
和未来 I/O backend，但本 ADR 不授权改变生产默认值。

## 模块边界

认证代码只在 `cfg(test)` 下编译，并按职责拆分：

- `authority/bench.rs`：顶层编排，创建每种 codec 的独立数据库和不可覆盖报告；
- `authority/bench/config.rs`：环境变量、持久路径、mount/leaf 拓扑、物理 HDD 声明、CRC policy、
  样本数和冻结范围；
- `authority/bench/workload.rs`：确定性多租户 Base/mixed-history 数据，checkpoint/update/delete，
  以及 query/oracle 身份；
- `authority/bench/sample.rs`：typed 与 authority baseline 的交替采样、结果摘要、trace、线程 CPU、
  进程 I/O 和块设备差分；
- `authority/bench/report.rs`：分布、配对区间、正确性与认证 verdict。

baseline 调用既有 `execute_bound_query` 权威执行器，不复制 Resource/Claim 的可见性、predicate、
projection、排序或 limit 语义。typed 臂调用公开 `Database::query`，必须看到
`storage_typed_scan` 收据且不得发生 admission fallback。benchmark-only adapter 可以复用编译、
planner 和 index capability，但不能进入生产 API 或通过环境变量改变线上查询路由。

## 冻结工作负载

每个 codec 使用独立 database，固定 seed 与 canonical Resource payload。默认值用于快速持久 smoke，
认证 runner 可在硬上限内放大；报告必须保存实际值和数据摘要。

1. `base_current`：至少 16 个租户，checkpoint 后重开；目标 tenant 约占 1/16，验证 typed tenant
   predicate 的页/extent 剪枝与 authority batch；
2. `base_historical`：在后续写入存在时读取 checkpoint snapshot，验证不可用新 source 不污染旧
   snapshot；
3. `mixed_current`：checkpoint 后执行确定性 update、delete 与新建，覆盖 Base、Run/delta winner；
4. `mixed_historical`：读取更新前 snapshot，强制 closure 复核并验证旧版本仍可见；
5. payload 至少覆盖 128 B 与 4 KiB，数据模式覆盖高可压缩和确定性高熵；正式物理认证还必须分别
   运行两类，不能用混合平均隐藏某一类回退。

每 case 至少 30 对样本。第 `n` 对按奇偶交换 typed/baseline 顺序；每次执行相同 operation count。
两臂的 canonical response digest、row count、snapshot 和实际访问算子必须逐样本一致。COUNT 可减少
结果物化，但至少另有一个 ordered ID projection case 防止错误集合被相同计数掩盖。

## 介质、cache 与测量边界

scratch root 与 report 必须是调用方提供的已存在持久路径，拒绝 `/tmp`、`/dev/shm`、tmpfs、
ramfs 和覆盖已有报告。report 必须与数据 root 绑定到同一 mount，避免把结果落到易失介质。工具
不自行 drop 全局 page cache；cache protocol 由独占 runner 显式声明为 warm、cold 或 mixed，并
写明具体步骤。普通 reopen 只能称 warm/OS-cache-unknown。

工具通过共通 block-device testkit 从 mount `MAJ:MIN` 递归到全部 leaf，保存 model、rotation、
logical block size 和每臂 `/sys/class/block/*/stat` checked delta。以下条件全部满足才可进入物理
HDD候选裁决：

- 显式 certification 开关、独占宿主与含 warm/cold/mixed 的 cache protocol；
- runner 声明的 leaf 集合与自动发现集合精确相等；
- 每个 leaf 都证明 `rotational=1`，model 非 virtual/QEMU/loop/ram/NVMe；
- 报告声明并保存 HDD 型号、CMR/SMR、转速、控制器、盘数、RAID、filesystem、mount options、
  scheduler、write cache 与电源策略；缺一项只能生成 persistent-regression 报告；
- 相关生产和测试路径 clean tree，revision 固定；每臂块设备 counter 均可读且不回退。

虚拟 `ROTA=1`、共享盘、零 physical read、单样本或 warm cache 不得表述为物理 HDD/cold 认证。
进程 `/proc/self/io` 不是设备 request；source calls 也不是 seek，报告中保持分层。

## CRC、压缩与 SIMD 裁决

磁盘格式继续使用 CRC-32/ISO-HDLC。每个报告进程只能选择一次 `auto`、`portable` 或
`hardware`，并保存实际 backend、capability 与 fallback reason；同一组 physical-HDD case 必须
分别运行 portable 与 auto，hardware 仅在能力存在时运行。结果摘要与持久文件 identity 在所有
kernel 和 x86-64/ARM64 间必须一致。CRC 错误、长度、codec identity、膨胀上限与 decoded CRC
不能为性能而跳过。

Raw、Adaptive LZ4 fast 与 Adaptive Zstandard level 1 分别建库、checkpoint、重开和采样。报告
保存 candidate/statistics/authority/closure source calls/bytes、payload pages/extents、codec 与 CRC
工作量、文件大小、wall、current-thread execution/run-delay、RSS 和进程/设备 I/O。codec 的选择
必须以端到端 typed query 和维护成本共同裁决，不能只看压缩比或纯 CPU microbenchmark。

现有安全依赖可在内部使用已审计的架构优化；业务模块不增加 intrinsic 或 unsafe。若未来 profile
证明 typed compare、整数 decode 或复制是主要 CPU 瓶颈，必须通过独立 kernel registry 引入：
portable authority、运行时 dispatch、短/非对齐/tail/损坏差分、固定 fixture、两架构原生测试和
端到端收益缺一不可。无证据时“不增加自写 SIMD”是有效裁决。

## I/O backend 与队列实验

blocking positioned read 是权威默认。认证报告必须保存生产 trace 中实际 backend，不把配置名
当作使用证据。未来 `io_uring` adapter 只能位于同一 device governor 后，并在初始化 probe、
opcode/self-test、bounded in-flight bytes、deadline 停止提交、取消后收割、short/error 和故障
回退合同完成后加入此工具。

物理 HDD 的 backend 矩阵至少覆盖 queue depth 1/2/4、16/64/256 KiB 和 1 MiB 请求、顺序/分散
候选、前台单独以及 checkpoint/compaction/backup 干扰。每次只改变一个变量；Direct I/O 需另行
解决对齐、尾部、filesystem 与 cache 语义。本 ADR 不实现或默认启用 `io_uring`/Direct I/O。

## 认证阈值

认证首先要求所有 oracle、损坏/恢复、预算和资源归零门禁通过。某 codec/kernel/backend 进入某
架构的 auto profile，还必须在该架构目标物理 HDD 上同时满足：

1. 指定主 workload 的 typed 端到端吞吐或关键 P95 相对相同配置 baseline 改善至少 10%，配对
   mean 95% 区间不跨零；
2. 其他核心 case 的 P95 回退不超过 3%，P99 回退不超过 5%；
3. 峰值 RSS、受管内存、in-flight bytes 和物理写放大增加不超过 10%；
4. 高熵、小 payload、queue depth 1 与低选择性路径无显著固定成本回退；
5. 24 小时初验、7 天候选和 30 天长稳中，WAL、source、checkpoint、compaction、index 和
   maintenance debt 不持续增长；
6. x86-64 与 ARM64 原生 runner 分别通过；cross compile/QEMU 仅作诊断。

typed 路径本身还必须证明 candidate/authority/closure logical work 与实际结果规模守恒，deadline
与内存拒绝失败关闭。任一阈值失败仍保存新报告并标记 rejected，不删除坏样本或覆盖旧报告。

## 实施与开放门禁

实施顺序固定为：提交本设计；实现模块化 ignored harness 与无需真实设备的配置/parser测试；运行
workspace correctness、strict Clippy、架构与正式文档门禁；在可用持久工作盘做 smoke 并如实标注
介质；最后由专用双原生物理 HDD runner 产生认证报告。实现文件在接近 3,000 行前继续按职责拆分。

当前没有独占物理 HDD、可审计 cold-cache 和原生 ARM64 报告，因此 Raw、blocking positioned I/O
和既有 CRC auto 仍保持现状；LZ4/Zstandard 继续显式选择，`io_uring`、Direct I/O 与新增 SIMD
不因本 ADR 自动启用。

认证工具已经按上述五个职责模块落地；其中 workload 内再分离确定性 fixture/case，sample 通过
benchmark-only `EngineQueryStatistics` constructor 复用同一 planner/statistics 与旧 authority
执行器。入口脚本固定 production profile，非 ignored 单元测试覆盖 codec identity、HDD 声明、
case/snapshot、percentile/reduction 和不可用进程计数语义。

本机 `${PERSISTENT_DIR}` ext4 的 256×128 B 最小 smoke 完成三 codec、七 case、每臂 30 样本及全部结果
oracle。首轮识别出 671 个物理候选中 655 个为 fallback；ADR-0173 的源 schema 剪枝后降至
55/39，三 codec typed P95 下降 44.3%～64.7%。但 warm 小数据 wall 仍回退，因此不改变默认。
设备为共享 Virtual Disk，未提供 leaf/cache/独占声明，报告明确为 persistent regression。完整数据和开放门禁见
[Engine Typed HDD 验证记录](../ENGINE_TYPED_HDD_VERIFICATION.md)。
