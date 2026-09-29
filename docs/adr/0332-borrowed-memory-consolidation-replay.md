# ADR 0332：Memory 巩固借用式确定性回放

- 状态：Implemented Core；恢复父池由ADR-0333关闭，完整启动RSS与物理介质证据保持开放
- 日期：2026-09-29
- 依赖：ADR-0330、ADR-0331

## 背景

在线巩固已经由ADR-0331治理两遍计划、输出物化和WAL buffer，但恢复校验仍从持久`consolidation + memory`
克隆一份`MemoryConsolidationRequest`，再调用在线构造器生成第二份完整期望record后逐对象比较。该路径语义严格，却会同时
持有原record、请求content/text/source副本、规范ID集合和完整期望record；恢复大记录时峰值与record大小同阶重复增长。

恢复不能简单信任持久proof，也不能为了省内存跳过隐藏负反馈、策略或字段校验。优化必须保持原有corruption失败关闭语义。

## 决策

1. 引入只借用`mode/source/agent/content/text/event_time`的内部`ConsolidationInput`。在线入口从公共request借用；恢复从
   持久record借用，不复制content、text或source列表。
2. 在线构造仍由`memory_consolidation.rs`负责生成唯一record；恢复改走独立直接验证器，不调用record构造器。验证器复用
   同一策略计划，生成一次规范source/feedback/receipt/evidence集合，随后逐字段比较持久consolidation、Memory和derivation。
3. proof输入使用同一结构与字段顺序直接序列化到BLAKE3 sink；content的规范JSON也由共享语义遍历直接写入摘要sink，
   在线与恢复必须调用同一摘要函数，禁止保留与content或proof大小同阶的JSON字符串/buffer。
4. 恢复输入形状使用无输出JSON计数验证content的1 MiB边界，并检查ID、source严格排序/唯一、版本、目标interval和派生字段。
   任一漂移返回corruption，且发生在Storage publication之前。
5. 本批消除的是请求副本和第二份完整期望record。规范ID集合仍由现有两遍策略核物化；ADR-0333已将该工作集接入独立
   recovery child和process retained-memory父池，但Engine State、解码对象及全启动RSS仍是独立所有权域，不能声称
   全恢复常量内存。

## 模块边界

- `engine/memory_consolidation_plan.rs`定义借用输入并保持领域扫描/规范集合物化；
- `engine/memory_consolidation.rs`保留在线构造、共享proof摘要和恢复入口；
- `engine/memory_consolidation_replay.rs`只做持久字段/形状直接验证，不提交、不修改State；
- 新生产Rust文件继续低于3,000行。

## 验收

1. 既有Lesson/Procedure记录在WAL重启和backup restore后通过；proof字节保持不变；
2. source顺序/集合、feedback、receipt、evidence、policy、snapshot、target、Memory interval、content/text和derivation任一漂移均
   在应用前按corruption拒绝；
3. 回放实现不克隆content/text，不构造第二个`MemoryConsolidationRecord`或`MemoryRecord`；
4. 在线低额度、64×256规划性能、全workspace、fault-injection及持久盘E2E无回归；
5. 规范ID集合的恢复父池和64×256 resident回放门禁由ADR-0333关闭；完整启动RSS/cgroup和物理HDD恢复报告继续开放。

## 当前证据

- 共享规范JSON摘要oracle证明流式摘要与原有保留字符串的BLAKE3字节完全相同；
- 直接回放测试以在线构造的规范record为基线，成功接受原记录，并分别篡改consolidation的tenant、identity、mode、
  source顺序/集合、feedback/receipt/evidence、target、snapshot、时间、policy、proof和commit sequence，全部按corruption拒绝；
- 同一测试逐项篡改派生Memory的tenant、identity、kind、agent、content、text、source digest、provenance、event/expiry、
  MVCC interval、deleted及derivation全部字段，全部按corruption拒绝；
- 既有Lesson WAL重启与backup restore、Procedure证明完整性、低额度零副作用和重复Evidence去重oracle继续通过；
- 实现不构造恢复request或第二份期望record；生产模块与测试模块均远低于3,000行。
