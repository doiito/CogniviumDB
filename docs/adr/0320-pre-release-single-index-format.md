# ADR 0320：预发布阶段单一索引格式策略

- 状态：Accepted
- 日期：2026-09-28
- 取代：ADR-0303、ADR-0315中保留分页向量1.0～1.2兼容路径的决定

## 背景

分页向量的`FormatVersion`描述磁盘索引制品的wire/layout版本，不是CogniviumDB产品版本。1.2使用按tenant和Resource
ID组织的FP32分页文件，并用独立的量化directory/route/data作为可选候选层；1.3改为六文件分区局部性布局：partition
model、quantization model、FP32 authority data、quantized candidate data、Partition Directory和Point Route。

项目尚未正式发布，不存在承诺读取的生产代际，也没有必须原地升级的用户数据。此时维护旧格式会把每次修改扩散到
builder、open、scrub、backup/restore、内存计划、故障矩阵、跨架构golden和性能测试，却不产生真实用户价值。

## 决策

首次正式发布只支持分页向量format 1.3：

- `preferred_format`、descriptor校验、build、range open、scrub、备份恢复和SDK可见能力最终只接受1.3；
- 删除1.0～1.2生产reader/writer及其兼容分支，不提供迁移工具，也不把开发期artifact视为持久兼容合同；
- 保留显式major/minor字段及严格未知版本拒绝，为正式发布后的兼容演进建立边界；
- 1.2算法实现中仍有价值的分页codec、量化SPI、预算、排序和测试oracle应下沉为1.3复用组件，而不是保留第二套磁盘格式；
- 开发切换以完整纵向链路为一个提交序列。1.3 writer尚不能产生可由1.3 reader完整验证和查询的制品时，不得只把
  `preferred_format`改为1.3制造虚假可用状态。

## 删除门禁

单格式切换完成必须同时有以下证据：

1. buffered与External build均产生规范六文件，Manifest只包含六个最终文件；
2. publish后range reopen先完成FullArtifact scrub，再发布可查询Index；
3. KNN、VectorRerank和delta overlay E2E与FP32 oracle一致，预算少1、损坏及模型错配全部失败关闭；
4. backup/restore后重启读取同一代际，且错误descriptor/config/Manifest不能打开；
5. x86-64与ARM64交叉编译、原生互产互读、物理HDD性能和长期RSS门禁通过；
6. repository中不存在接受1.0～1.2 descriptor或写出旧文件集合的生产代码，旧格式测试只允许保留为算法oracle且不得
   通过Provider入口执行。

## 结果

当前开发工作不再为1.2兼容投入成本。1.3成为唯一发布目标；版本机制本身保留，因为正式发布后未知版本拒绝、备份恢复
和滚动升级仍需要明确的磁盘合同。
