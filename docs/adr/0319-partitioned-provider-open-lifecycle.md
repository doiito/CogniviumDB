# ADR 0319：分区代际 Provider 打开生命周期

- 状态：Implemented；1.3 external produce/read/open/restart及唯一格式切换已完成
- 日期：2026-09-28
- 关联：ADR-0315、ADR-0318

## 决策

format 1.3 的读取与生产实现可以分步开发，但最终切换必须原子完成：Provider的preferred、build、open、scrub、
backup/restore和测试只保留同一条1.3规范路径。开发中不得仅修改版本号而继续生产1.2文件，也不得发布只能读不能写的
半激活Provider。预发布单格式策略及删除旧分支的边界由ADR-0320规定。

打开实现置于独立`partition_runtime`模块，严格分为三个阶段：

1. 只读规划检查descriptor/config/Manifest绑定和精确六文件集合，只读取固定header，并以配置中的模型文件与常驻内存
   硬上限计算FullArtifact scrub瞬时峰值、模型重开峰值和查询对象常驻上界；
2. 内存准入成功后，在任何查询对象发布前执行自描述FullArtifact scrub，验证全部文件强摘要、双模型、双data等势、
   assignment、directory双向覆盖及Point Route到FP32等势单射；
3. scrub成功后重新打开模型和只读索引，复核所有跨文件identity，构造六文件查询kernel。运行期不依赖构建plan，
   只保留range source所有权、类型化打开证明及经过验证的运行时对象。

## 预算与失败语义

同步启动打开没有请求级deadline，使用显式`Deadline::unbounded()`；普通查询仍必须使用调用方deadline。候选上界来自
FP32 header记录数，I/O上界来自Manifest长度、页大小及Point Route反向验证的最坏批次重读，全部算术检查溢出。
模型文件大小和模型常驻空间均受规范配置硬限制，`open_range_memory`不得在内存准入前读取完整模型payload。

任何预算、摘要、registry、identity、文件集合、shape或模型常驻上界错误都在返回Index之前失败；不得降级为跳过
FullArtifact证明或全量FP32扫描。管理scrub重新读取底层制品，并继承调用方的绝对deadline。

## 查询与overlay

分区KNN候选深度为`max(k * rerank_factor, k + tenant_overlay_count)`，并受`max_rerank_candidates`硬限制；无法保证
delete/update补位时明确失败。overlay在base I/O前预付，由kernel做确定性遮蔽和精确评分。VectorRerank使用Point
Route定位FP32 authority页，不经过量化近似评分。

## 激活边界

本ADR已关闭1.3制品的Provider external produce与Engine restart读取设计，ADR-0322已关闭完整数据库backup/restore E2E。
ADR-0328已在软件正确性、恢复和故障门禁闭合后一次性将唯一格式切换为1.3并删除1.0～1.2生产分支。
双原生架构互产互读、物理HDD性能/故障门禁及长期RSS证据继续作为正式发布门禁。

## 实现结果

`partition_runtime`将header-only内存规划、FullArtifact scrub和模型/reader重开隔离为三个阶段。模型文件及常驻上限来自
规范配置；内存准入前不读取模型payload。partitioner SPI新增每条assignment精确candidate-work声明，避免runtime写死
centroid算法成本；partition与quantization模型prepared query也各自声明内存合同。Provider format 1.3 range-open在返回Index前验证六文件强摘要与跨文件语义；运行时已接通KNN、FP32
VectorRerank、delta overlay和再次管理scrub。损坏量化模型可通过header规划，但必在对象发布前由Manifest scrub拒绝。
Provider external build现以最终merge run为唯一FP32 authority，在读取source前完成保守准入，训练双模型并经一次
locality sort流式生成六文件；实际计划必须证明不超过准入上界。空/非空代际均通过Store发布、重开和查询，通用
buffered writer对1.3失败关闭。
