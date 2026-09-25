# ADR 0291：learned-sparse 有界 External generation

- 状态：Implemented（软件构建链路）；物理介质、双原生与真实模型认证仍开放
- 日期：2026-09-25
- 关联：ADR-0282～0286、Index ExternalBuild SPI、ArtifactStore、ResourceGovernor

## 问题

learned-sparse 的四文件分页格式、range-open、base+delta 与 FullArtifact scrub 已经具备，但 generation 仍先把全部 `SparseDocument` 和 posting 聚合在内存。数据量增长时，这会同时保留权威投影、按 term 的容器和四个制品缓冲，不符合生产内存硬上限。

## 决策

1. `IndexDeltaSource` 增加默认失败的 typed sparse 逐条读取能力。旧 Provider 仍只读取 `IndexDelta`；sparse Provider 只读取 `SparseDocument`，错用在任何 workspace I/O 前失败。
2. Engine 对一个固定 State snapshot 先做 O(1) 额外内存的 shape pass，精确计数并冻结 snapshot、输入字节和单记录上界；build pass 再逐条运行已验证的本地模型并产生 typed document。不持有全量 document 向量。
3. 每个 document 展开为一条 document-tag 记录与 N 条 posting-tag 记录。run 的规范顺序为 tag，然后分别按 `(tenant, resource)` 与 `(tenant, term, resource)` 排序。固定内存 chunk 生成私有 scratch run，固定 fan-in 归并到一个最终 run；重复 document 或 posting key 失败关闭。
4. run header/footer 绑定格式、snapshot、config digest、记录/字节上界、实际计数、首尾 key 和 BLAKE3；每条记录有 CRC。合并与最终布局每次重开 scratch 都重验身份与完整性。顺序读取使用配置化有界readahead window，窗口按每个并发merge reader计入冻结内存计划，禁止逐record positioned I/O。
5. `documents`、`postings`、`terms` 发射器从最终 run 多遍顺扫。目录第一遍只保留有上限的 root 路由和单 leaf，随后按相同确定性分页重放 leaf；不保留全量目录或 posting。最后使用 workspace 返回的真实文件摘要生成 meta。
6. 计划在消费 source 前冻结 run memory、fan-in/pass、scratch/final/workspace 字节、scratch entry 和四个 final file。实际 source、run、归并、布局与 workspace receipt 必须全部不超计划。
7. 空 snapshot 直接发射规范空四文件，不伪造 run。成功后删除最终 scratch；错误、unwind 与进程退出继续由 store-owned staging/reconcile 负责。

## 不采用的方案

- 先生成全量 typed documents 再调用 buffered builder：仍然是数据量相关内存。
- 对 document 和 posting 分别重做模型推理：会翻倍主要 CPU 成本，且扩大两遍结果漂移面。
- 把 learned sparse 复制到新的通用稀疏索引格式：会分叉已经验证的四文件 query/scrub 语义。
- 默认开启 SIMD、`io_uring` 或 Direct I/O：当前瓶颈包含模型推理、顺序 spill/merge 和 fsync，必须先有物理介质 A/B 证据。

## 验收

- buffered/external 对空、单页、multi-run/multi-pass 输入产生逐字节相同的四文件；
- resident/paged/external 查询 score bits、排序、tenant 隔离与 base+delta 语义相同；
- source 漂移、重复 key、损坏 run、少一内存/容量/I/O/候选额度、截断、尾随字节、中间错误/unwind 均失败关闭；
- Engine build→ready→activate→query→restart→catch-up→backup/restore 使用 External publication，并观测到非零 external receipt；
- x86-64/ARM64 互产互读，以及持久 HDD 上 cold/warm/mixed 30 对性能与长稳，是生产启用前独立硬门禁。

## 性能验证设计

组件基准必须在显式的持久根目录中为每个样本创建全新Store，拒绝`/tmp`、`/dev/shm`、tmpfs与ramfs。默认至少10,000个document、每个16个非零项、30个样本；每个样本分别计时External build+durable publication、verified-range open、固定typed query和`FullArtifact` scrub，并保存receipt、workspace峰值、artifact字节、进程逻辑/物理I/O与高水位RSS。synthetic source生成计入build计时，但不包含真实模型推理，报告必须明确该边界。

该组件报告只用于持续回归与资源合同验证。物理HDD认证另需独占宿主、设备拓扑/旋转属性证明、cold/warm/mixed与前台查询/backup干扰矩阵；共享虚拟ext4或physical-read为零的结果不得用于选择SIMD、压缩、Direct I/O、`io_uring`或关闭HDD门禁。x86-64和ARM64必须各自在原生runner重复执行并互换制品。

## 实现状态（2026-09-25）

`index-sparse-paged` 已声明 `External` 构建模式，并实现 typed sparse source、冻结计划、受限 chunk spill、逐记录 CRC 与全 run BLAKE3、固定 fan-in 多轮归并、重复 key 拒绝，以及 documents/terms/postings/meta 四文件的多遍有界发射。run reader使用配置化顺序窗口，merge峰值按`fan_in × window`计费。最终文件仍使用既有分页格式；发布后按 verified-range 重开并验证，随后由 Engine 执行 `FullArtifact` scrub，未引入第二套查询格式。

Engine 的 `claim-sparse` generation 已改为 O(1) 额外内存的 authority shape pass 与逐 Claim 推理 source，调用共通 `build_external_and_publish`；全量 `SparseDocument`/posting 不再驻留。LocalArtifactStore 对 typed source 的 snapshot、记录数、输入字节、单记录和单文本上界逐条复核，并让 scratch/final/Manifest 继续处于同一容量与原子发布合同中。

自动化覆盖空 generation、multi-run/multi-pass、External 与 buffered 四文件逐字节相同、typed query、`FullArtifact` scrub、容量计划在 source 消费前拒绝，以及 run header/footer/record 损坏。ADR-0292进一步以真实多run builder关闭20个Error、8个panic和16个独立进程退出case，并让进程退出残留由Store私有staging协调；旧代摘要、失败代可见性、容量归零和健康重试均逐项验证。持久ext4 10k×16、30样本的前后复测中，256 KiB窗口把scratch read calls从4,140,458降至862，build P50/P95从3.545/3.690 s降至1.884/2.021 s；读字节、13,077,945-byte artifact与语义结果保持不变。该设备是共享Virtual Disk，30个样本只有一个报告4 KiB physical read，其余为零，不构成物理HDD结论。真实离线模型全生命周期 E2E、物理 HDD 性能/长稳和当前提交的原生 x86-64/ARM64 互产互读仍是生产启用硬门禁。
