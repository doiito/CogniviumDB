# 分区向量 Runtime Open 验证

日期：2026-09-28  
状态：format 1.3 external producer、read/open/restart、KNN、rerank、overlay与管理scrub完成；default切换和非功能门禁开放

## 已实现合同

- `partition_runtime`只用Manifest和六文件固定header生成打开内存计划；完整partition/quantization model payload只能在
  `IndexMemoryRuntime`完成reservation后读取。
- 文件集合必须精确包含partition model、quantization model、FP32 data、quantized data、Partition Directory和Point
  Route。文件长度、descriptor/config/Manifest seed、模型provider/spec、数据identity与跨文件摘要全部失败关闭。
- 首次对象发布前必须取得`full_artifact=true`证明，覆盖Manifest强摘要、逐record assignment、双data等势、directory
  双向覆盖和Point Route到FP32等势单射；没有“仅结构验证”降级路径。
- partitioner provider通过`assignment_candidate_work(spec)`声明每条assignment的候选预算。runtime以记录数乘provider
  工作量并检查溢出，不把centroid的`partition_count`成本固化到通用层。
- partition model与segmented quantization model分别声明prepared-query内存；组合query plan计入两者瞬时峰值，
  overlay ID/引用及query normalization都在共享查询内存reservation成功后分配。
- KNN按固定`nprobe`读取物理连续量化range并通过Point Route读取唯一FP32页；overlay候选深度至少为
  `k + tenant_overlay_count`。VectorRerank直接定位FP32 authority，不把近似分数作为公开最终分数。
- 管理scrub重新读取底层六文件，预付完整候选/I/O上界并继承调用方绝对deadline。同步启动使用显式unbounded lifecycle
  deadline，不改变普通请求必须有deadline的合同。

## 自动验证

真实六文件测试先通过Store workspace发布代际，再经`IndexMemoryRuntime::open_range`重启打开。测试覆盖：

- Provider external build从最终去重/删除后的merge authority训练双模型，经受治理locality sort一次生成六文件；
- Engine权威shape pass产生绑定键总量/最大值和向量bit摘要的常量空间projection；format 1.3计划据此计算run、
  locality、route、directory和data上界，builder真实消费时重算完整projection，来源漂移不会发布；
- 五条更新/重复/删除输入归并为两条权威记录，发布、重开、KNN、rerank和overlay贯通；
- 空authority也走相同六文件生命周期，通用buffered writer对1.3失败关闭；
- format 1.3 capability与descriptor/Manifest绑定；
- 打开后96条记录统计、KNN、显式rerank、delta upsert overlay和FullArtifact管理scrub；
- 同长度量化模型payload单bit损坏：header内存规划成功，但完整打开返回`ARTIFACT_SCRUB_CORRUPT`，未发布Index；
- provider声明assignment工作量，预算按`records × work_per_assignment`执行；
- Poincaré/Lorentz通过single-partition与exact-FP32 provider完成external build、六文件发布、重开、全候选扫描、
  FP32精排、overlay和FullArtifact验证，结果逐bit等于统一精确距离oracle；
- format 1.3查询补齐量化records/pages/extents/bytes观测，不再只统计旧1.2量化路径；
- 完整crate测试、严格Clippy、x86-64/ARM64编译和架构/正式文档门禁。

## 尚未关闭

该里程碑不等于format 1.3正式激活。Provider external writer已接入组合六文件producer，但`preferred_format`尚未原子切换；
完整数据库backup/restore E2E已由[Format 1.3备份恢复验证](VECTOR_FORMAT_1_3_BACKUP_RESTORE_VERIFICATION.md)关闭，
完整软件组合故障矩阵已由[ADR-0324](adr/0324-format-1-3-external-fault-matrix.md)关闭，2,034-case确定性格式变异门禁
已由[ADR-0325](adr/0325-format-1-3-adversarial-mutation-gate.md)关闭；[规模验证](VECTOR_FORMAT_1_3_SCALE_VERIFICATION.md)
已通过干净提交持久盘smoke，但正式百万形状、原生ARM64互产互读、物理HDD cold/warm/mixed性能、长期RSS及长期
coverage-guided fuzz仍需完成。双曲距离的1.3正确性能力边界已由
[ADR-0323](adr/0323-format-1-3-hyperbolic-exact-baseline.md)关闭，但高压缩近似后端、领域质量和物理性能仍开放。ADR-0320
要求全部发布门禁完成后删除1.0～1.2生产分支，只保留1.3。
