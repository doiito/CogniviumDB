# ADR-0092：分页全文规模与性能门禁设计

- 状态：1m capacity及x86-64虚拟盘codec分布完成；物理介质与ARM64认证开放
- 日期：2026-09-12
- 关联：ADR-0048、ADR-0089、ADR-0090、ADR-0091

## 目标

建立可重复、可审计的分页全文External构建与查询报告，先验证1m短文档能在默认4 GiB父池、2 GiB Provider Runtime下完成，再用30组交替样本比较Raw/LZ4/Zstandard。报告必须位于调用方明确提供的持久路径，并记录文件系统、块设备、CPU架构、CRC kernel、源码状态、原始样本和限制；`/tmp`、tmpfs、单次wall time或warm page cache不得冒充物理HDD结论。

## 工作负载

生成器实现`IndexDeltaSource`，不预先保存文档。文档ID固定宽度，tenant固定，文本由选择性term、公共term、phrase与Unicode term确定性组成；shape第一遍精确累计records、owned bytes、最大单record和最大text，构建第二遍按ordinal生成相同内容。生成器digest绑定数据规模和规则版本。

门禁分两层：

1. `scale`：默认1,000,000文档、Raw、至少1次。必须证明source bytes大于32 MiB run pool、产生多run和真实merge、Runtime peak不超过2 GiB、scratch/final/receipt守恒、发布后无staging、open/query owner释放归零；Any/All/Phrase结果与解析式oracle一致。
2. `codec`：默认100,000文档、Raw/LZ4-fast/Zstandard-level1、每case 30次交替。三个codec的候选ID与score bits摘要必须一致；保存build/open/query分布、配对95%区间、artifact ratio、source calls/bytes、logical codec/CRC工作量与process I/O。

本ADR先实现同一测试入口和scale报告；codec 30样本可复用入口逐codec运行并在后续比较器中汇总。低于规定规模或样本数只能标记`smoke-only`，不能关闭门禁。

## 资源与正确性硬门槛

- Runtime hard limit固定2 GiB，query pool固定256 MiB；成功后两者used均为零。
- source records/bytes、spill runs、merge passes、scratch peak/entries、final bytes/files和workspace调用必须与receipt相符；三个final且所有scratch均删除。
- 查询预算覆盖计划读取但保持有限，deadline固定；每个查询至少触发目录和data读取及页校验，checksum failure为零。
- report路径必须事先不存在，benchmark root必须已存在且不是`tmpfs`；临时namespace在该root内创建。
- 工作树除用户自有`.gitignore`外有改动时仍可生成诊断报告，但`source_dirty=true`，不得作为发布认证。
- 保存process minor/major faults、CPU ticks、high-water RSS、storage read/write bytes和syscall计数；物理计数为零时只解释为缓存路径。

## 性能裁决

虚拟持久ext4只用于回归和资源证明，不设置“必须快于内存”的错误目标。物理HDD最终裁决要求x86-64和ARM64分别在指定同型号设备执行：cold/warm build与选择性/高频/phrase查询各30组，报告p50/p95/p99和配对95%区间；压缩默认切换需要同时满足查询P95不回退超过5%、构建P95不回退超过10%，且artifact或实际设备读取平均下降至少20%。

只有profile显示CRC、varint或posting交集CPU占端到端显著比例，才为x86-64与ARM64分别增加可替换SIMD kernel；结果字节、score bits和错误边界必须完全相同。只有队列等待和小随机I/O占主导且两架构内核支持时才评估`io_uring`；Direct I/O还必须解决对齐、尾页、缓存策略和故障注入。未经双架构物理介质A/B，不改变portable positioned I/O与Raw默认值。

## 实施顺序

1. 实现生成器、报告schema、解析式查询oracle和持久路径拒绝。
2. 先运行小规模smoke，验证失败与账本；再在`/dev-data`执行1m Raw scale。
3. 根据报告定位run/merge/final/query瓶颈，先优化算法与I/O形状，再决定是否需要codec/SIMD/I/O后端实验。
4. 补30样本codec与双原生物理HDD报告；只有全部硬门禁满足才更新默认策略。

## 实施记录

- 2026-09-12：实现独立ignored production-profile门禁。游标source两遍确定性生成、四维shape、External receipt/workspace/capacity/父内存守恒、无staging、VerifiedRange open及Any/All/Phrase/missing解析式oracle已在10k smoke通过。
- harness拒绝`/tmp`、`/dev/shm`、tmpfs与ramfs，报告路径必须预先不存在；报告记录源码状态、文件系统、CRC kernel、构建/open/query、逻辑I/O、process I/O、峰值内存和已知限制。10k仅验证工具本身，未保留为规模证据；后续clean-tree 1m报告已执行并归档如下。
- clean-tree提交`c11f36b`的[1m Raw报告](../performance-reports/2026-09-12-paged-fulltext-1m-scale.json)在`/dev/sdd1`持久ext4完成：37.161 s构建并耐久发布，83个初始run、3个归并轮次，三文件562.41 MiB；Runtime声明峰值65.03 MiB/2 GiB，query峰值29.77 MiB/256 MiB，结束used均为零。scratch峰值972.02 MiB，累计写1.64 GiB、读5.62 GiB，所有103个scratch均删除；Any/All/Phrase为1.18/1.92/2.04 ms，missing为0.20 ms，25次source read共1.41 MiB，零CRC/读取错误。
- 该单样本关闭1m默认Provider配额与资源守恒，不关闭延迟分布或物理HDD。OS计数仅28 KiB storage read，表明查询主要命中cache。容量准入保守预留46.62 GiB，而实际process storage write约2.19 GiB；它没有导致本次拒绝，但属于需要以可信Analyzer输出shape继续收紧的容量放大项，不能据此放宽Store失败关闭规则。
- ADR-0094随后完成x86-64持久虚拟盘100k×30 codec分布；两候选均因至少一类分布违反query/build/artifact硬门槛而被拒绝成为默认。物理HDD与原生ARM64的相同矩阵仍开放。
