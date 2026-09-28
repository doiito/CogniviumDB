# ADR 0321：Format 1.3 外部构建唯一写入链路

- 状态：Accepted
- 日期：2026-09-28
- 依赖：ADR-0320

## 背景

Format 1.3 的读取、全量校验和查询链路已经以六个自描述文件为边界，但 Provider 的外部构建入口仍写出开发期旧布局。
索引源可能远大于内存，且包含同一资源的多次更新和删除；写入链路必须在消费源之前完成内存、scratch、最终文件和
文件数准入，不能在训练后再临时扩大额度。

## 决策

Format 1.3 只保留一条生产写入链路：

0. Provider 声明 `IndexBuildMode::External`；通用 buffered `build_memory/create` 对1.3失败关闭，防止绕过 Store workspace
   和 seekable scratch 治理。小数据集仍进入同一 external 链路，不维护第二套 writer。
1. 现有外部 spill/merge 负责按 `(tenant, resource)` 归并，按 commit 与输入顺序确定最终值，并在最终 merge 时丢弃
   tombstone。其最终 run 是本次构建唯一的 FP32 权威输入；不生成、也不读取旧布局中间文件。
2. 分区模型和量化模型分别从同一个可重放权威 run 训练。模型文件大小、打开峰值和常驻内存均受配置硬上限约束，
   provider 私有内存声明必须落在事前准入计划内。分段量化SPI必须在训练前声明固定宽度编码上界；不能提供该合同的
   provider不得进入1.3 external build。
3. 分区模型为每个权威向量生成 `(partition, locality)`，随后按
   `(tenant, partition, locality, resource)` 做一次受治理外排。FP32 authority 与 quantized candidate 都从这个最终
   locality run 重放，禁止分别排序或收集全量记录。
4. Point Route 只从最终 FP32 页观察派生；Partition Directory 只从已重开并校验的 FP32/quantized 文件范围派生。
   最终发布集合固定为 partition model、quantization model、FP32 data、quantized data、Point Route 和
   Partition Directory 六个文件。
5. 空权威流仍训练规范空模型并发布规范六文件，保证空索引与非空索引使用同一恢复、备份和打开路径。

## 两级计划与准入证明

Provider 在读取源之前使用 `ExternalBuildSourceShape`、配置硬上限和已注册算法的内存声明建立保守计划。计划按最大记录数、
最大允许键长和最坏一记录一页计算，并覆盖以下互斥阶段的最大值：

- source spill/merge；
- 保留最终 merge run 时的模型训练和 locality sort；
- 保留最终 locality run 时的六文件精确规划、生成、重开与结构校验。

去重完成后可以得到实际键长、记录数、模型摘要和页面布局，此时建立精确 `PartitionedGenerationPlan`。开始写最终文件前，
必须证明精确模型内存、locality sort、六文件 scratch、final bytes、文件数和共存 workspace 均不超过事前计划；证明失败则
关闭构建，不得扩大计划。

## 故障与可见性

- 所有写入发生在 Store 拥有的 staging namespace；任意错误都不得产生可见 generation。
- 每个 scratch 必须由成功路径显式删除；成功返回前要求 scratch 计数为零、最终文件数恰好为六。
- 每个最终文件写入后必须重开并执行语义校验；结构scrub的I/O额度取自冻结文件上界，不使用无限额度；Manifest
  发布仍由 Store 在 producer 成功返回后完成。
- receipt 记录源记录数、去重后记录数、spill/merge 次数、实际 scratch 峰值、最终字节数及权威 run chain digest。

## 门禁

- 更新、重复和删除语义与 FP32 oracle 一致；空库和多 tenant 均可 publish/reopen/query。
- 事前计划少一字节、少一个 scratch entry、模型上限超限、模型错配和文件损坏均失败关闭。
- 同一输入、配置和 seed 在 x86-64/ARM64 产生一致的逻辑摘要；两种架构均通过编译和互读门禁。
- 持久磁盘 E2E 覆盖构建、发布、重启、全量 scrub、KNN、rerank、overlay、备份与恢复。

## 实现状态

Provider external build已接通上述唯一写入链路，真实Store测试覆盖更新/重复/删除归并、六文件精确集合、发布后重启、
KNN、rerank、overlay及规范空代际。通用buffered writer对1.3失败关闭。该实现尚未触发默认格式切换；完整数据库
backup/restore已由ADR-0322关闭，双曲距离在1.3布局中的正确性能力边界已由ADR-0323关闭，真实Provider/Store组合的
Error、panic和独立进程退出矩阵已由ADR-0324关闭；原生ARM64互产互读、物理HDD性能与长期RSS仍是激活硬门禁。
