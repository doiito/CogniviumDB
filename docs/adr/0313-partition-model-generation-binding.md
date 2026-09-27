# ADR 0313：分区模型与数据文件的同代际身份绑定

- 状态：Accepted foundation；五文件合同已由ADR-0315六文件生命周期扩展
- 日期：2026-09-28
- 关联：ADR-0307、ADR-0308、ADR-0311、ADR-0312

## 问题

四文件generation已经原子生成FP32 authority、量化候选、Point Route和Partition Directory，但它们只保存
`partition_model_digest`，模型文件仍由独立producer发布。若两者不在同一私有workspace，故障或调度竞争可能让
数据文件绑定一个未发布、不同generation或不同provider的模型。只比较provider私有artifact摘要也不足以绑定
provider ID、format、implementation和完整训练spec。

模型artifact在构建和后续打开期间还占用retained内存；若组合计划只计算page/sort/tree瞬时峰值，会低估模型与
数据构建并存阶段。

## 决策

### 规范模型计划

`PartitionModelFilePlan`冻结provider identity、partition spec、model shape、规范文件summary及memory：

- `summary.file_digest`是完整模型envelope的BLAKE3，包含header、provider ID、implementation与私有artifact；
- `shape.model_digest`继续只表示provider私有artifact，两者不得混用；
- retained bytes至少为artifact bytes；模型文件顺序readback阶段的peak再加入固定64 KiB验证窗口；
- 计划可从consume-once emitter无I/O取得，任何字段或memory漂移均失败关闭。

FP32 data、量化data、Point Route和Partition Directory中的`partition_model_digest`必须逐字节等于
`summary.file_digest`。模型spec/shape的dimension与partition count必须同时等于两份data page identity。上述
检查全部在workspace I/O前完成。

### 五文件生命周期

组合producer按以下固定顺序执行：

1. 写入`vector.partition-model.bin`并以64 KiB窗口完整重开验证；
2. 在模型final保持私有存活时执行FP32/Point Route复合流水线；
3. 写入并验证量化data；
4. 以双range cursor生成、scrub并verified-copy Partition Directory；
5. 五个final全部验证成功且所有scratch删除后才允许Store发布Manifest。

计划的final file count固定为5。模型写入阶段、`model final + FP32/route workspace`阶段、量化阶段和
`全部final + directory scratch`阶段分别计算，maximum workspace取真实生命周期最大值。模型artifact retained
bytes与每个后续阶段peak相加，不能因Arc共享而漏记，也不能把同一payload重复计费。

### 故障与验证级别

既有透明workspace fault decorator继续从新的成功路径自动发现全部调用，因此新增模型`write_final/open_final`
也必须逐点覆盖Error、panic和独立进程退出后的不可见性、重开协调与同generation重试。

五文件构建成功仍只声明`EmittedStructural`。`FullArtifact`必须从发布后的Manifest/range snapshot重新读取五个
文件，验证模型registry/config身份，并完成directory↔双data及Point Route↔FP32的双向证明；不得复用构建期
receipt冒充发布后证据。

## 验收

- 模型完整文件digest、私有artifact digest、dimension或partition count任一错配在workspace I/O前失败；
- 非空与空generation均恰好发布五个规范文件，Manifest与workspace计数一致；
- 模型final readback收据与独立模型producer逐字节相同；
- 五文件组合golden在x86-64/ARM64一致；
- 每个真实workspace调用的Error/panic/process-exit恢复矩阵全部通过；
- 单文件保持3000行以内，模型、数据、目录、route及组合协调器继续保持独立模块。

ADR-0314随后关闭发布后FullArtifact证明。本ADR自身不解除format 1.3硬闸；partition probe/range query、
quantization model final已由ADR-0315关闭；Engine生命周期、百万级RSS、双原生互产互读和物理HDD门禁仍须关闭。
