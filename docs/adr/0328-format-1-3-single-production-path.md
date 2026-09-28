# ADR 0328：Format 1.3 单一生产路径

- 状态：Accepted并已实现
- 日期：2026-09-28
- 依赖：ADR-0320、ADR-0321、ADR-0322、ADR-0324～0327

## 背景

分页向量的format版本是磁盘索引制品的wire/layout合同，不是CogniviumDB产品版本。项目尚未发布正式版本，
不存在必须读取的生产旧数据。继续保留1.0～1.2会要求每个新算法、资源合同、恢复路径和双架构门禁维护多套
reader、writer与测试矩阵，并使尚未承诺的开发制品变成事实兼容负担。

format 1.3已经完成六文件External producer、range reopen、FullArtifact scrub、查询、overlay、备份恢复、
软件组合故障矩阵、确定性变异和持久介质规模smoke，因此开发格式切换不再依赖尚未完成的发布性能认证。

## 决策

分页向量只保留format 1.3生产路径：

1. `PAGED_VECTOR_FORMAT`、`preferred_format`、capability协商、descriptor校验、构建、打开、查询和scrub只接受
   精确的1.3。其他版本在创建artifact workspace或读取artifact header前返回稳定的
   `UNSUPPORTED_INDEX_FORMAT`。
2. 删除1.0～1.2的metadata、directory、page-route、data、旧量化文件及其reader/writer/query生产代码，
   不用feature flag或不可达分支保留第二套格式。算法无关的SPI、codec、外排、资源治理和测试方法继续复用。
3. 1.3恰好发布六个文件：`vector.partition-model.bin`、`vector.quantization-model.bin`、
   `vector.partition-fp32.bin`、`vector.partition-codes.bin`、`vector.partition-directory.bin`和
   `vector.point-route.bin`。同一受治理workspace从最终authority依次完成profile、spill/merge和六文件发射；
   发布后必须从Store range重新打开并完成跨文件证明。
4. Provider只声明`External` build。`create`与`build_memory`不模拟内存全量writer，对合法1.3返回稳定的
   `INDEX_BUILD_MODE`；Engine依据Provider声明进入External plan/build/publish流程。
5. 配置规范化在计算config digest前补齐算法对。维度至少64且metric为L2/Cosine时，完全缺省配置选择
   RaBitQ4候选与centroid分区；低维、双曲或其他metric选择exact-FP32与single-partition。若只显式选择
   一侧，只有已知相容的RaBitQ4/centroid组合补成近似路径，其余使用保守exact/single缺省，绝不重写显式ID。
6. 默认模型文件/常驻上限根据dimension与partition count计算，并受全局绝对上限约束，避免小索引因历史固定
   1 GiB准入值耗尽默认查询池。所有乘加使用checked arithmetic，规范化结果进入摘要并可由SDK稳定重放。
7. Point Route locator的最小data offset绑定1.3分区数据固定header，而不是已删除旧格式header；构建、reader、
   writer和scrub使用同一常量。

## 模块边界

- `config.rs`只负责规范配置、算法配对和算法无关约束；具体实现由不可替换registry解析。
- `build/external/builder.rs`只编排profile、run与六文件发射；外排authority形状由`authority_plan.rs`提供。
- partition model、quantization model、data、directory、route、query、rerank和scrub保持独立模块；协调器不解析
  算法私有wire。
- 生产Rust文件继续执行尽量不超过3000行的架构门禁；删除旧代码后Provider入口与测试文件均显著低于该上限。

## 兼容与发布边界

旧开发artifact不可读是有意行为，不提供迁移工具。major/minor字段没有删除：首次正式发布后，未知版本拒绝、
备份恢复、滚动升级与明确迁移仍需要版本合同。届时新增格式必须先定义reader兼容窗口、迁移策略和退役条件，
不能再次用“尚未发布”作为删除已承诺格式的理由。

当前完成的是“唯一开发/生产代码路径”，不是“已经允许正式发布”。默认百万规模RSS、物理HDD cold/warm/mixed、
原生x86-64与ARM64互产互读、领域Recall/NDCG和长期coverage-guided fuzz仍是发布硬门禁。

## 验收

- 最小普通与双曲配置均能通过Engine公共build入口产生六文件，并在重启及备份恢复后查询；
- 1.0、1.1、1.2、未来minor和错误major全部在artifact I/O前拒绝；
- 显式完整配置不改写，单侧显式exact/single得到相容的保守补全；
- 所有format 1.3单元、故障、变异和Engine生命周期测试通过；
- workspace全功能check、strict Clippy、架构与正式文档门禁通过。
