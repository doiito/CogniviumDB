# ADR 0320：预发布阶段单一索引格式策略

- 状态：Accepted
- 日期：2026-09-28
- 修订：2026-09-28，开发期切换与发布认证解耦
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
- 开发期单格式切换与正式发布认证是两个正交状态。六文件writer、FullArtifact reader/query、backup/restore和确定性
  故障/损坏门禁完成后，立即把所有生产入口切到1.3；百万RSS、物理HDD、原生ARM64和长期fuzz仍是发布硬门禁，
  但不再作为继续接受1.0～1.2的理由；
- 分页向量只提供External build。通用`IndexProvider::create`/`build_memory`入口对合法1.3返回稳定build-mode错误，
  Engine按Provider声明选择External路径；不得为了形式上的buffered支持重新引入内存全量构建；
- 1.3配置必须具有可用的partition与candidate quantization默认值，使普通调用只指定dimension即可得到完整六文件；
  显式算法配置继续经registry、能力和资源合同校验。

## 开发期切换门禁

生产入口切换必须同时有以下证据：

1. External build产生规范六文件，Manifest只包含六个最终文件；buffered入口明确且稳定地拒绝；
2. publish后range reopen先完成FullArtifact scrub，再发布可查询Index；
3. KNN、VectorRerank和delta overlay E2E与FP32 oracle一致，预算少1、损坏及模型错配全部失败关闭；
4. backup/restore后重启读取同一代际，且错误descriptor/config/Manifest不能打开；
5. `preferred_format`、capability协商、plan/build/open/scrub及Engine普通build全部只接受1.3，1.0～1.2在读取artifact
   header或创建workspace之前失败；
6. repository中不存在接受1.0～1.2 descriptor或写出旧文件集合的生产入口；旧磁盘格式实现和fixture不保留，
   仅算法无关SPI、portable实现与质量方法可作为1.3 oracle继续存在。

## 正式发布门禁

单格式开发切换不降低发布标准。默认百万形状RSS、真实物理HDD cold/warm和干扰矩阵、原生x86-64/ARM64互产互读、
长期coverage-guided fuzz及领域质量集仍必须全部通过，才能把format 1.3标记为正式可发布。测试、文档和能力状态必须把
“唯一开发格式”和“已完成生产认证”分开表达。

## 结果

当前开发工作不再为1.2兼容投入成本。1.3成为唯一开发与发布目标；版本机制本身保留，因为正式发布后未知版本拒绝、
备份恢复和滚动升级仍需要明确的磁盘合同。切换后旧开发artifact不可读是有意行为，不提供迁移承诺。
