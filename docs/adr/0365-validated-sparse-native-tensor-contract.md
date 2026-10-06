# ADR-0365：稀疏原生推理张量合同的实际准入

日期：2026-10-06。状态：Accepted；本设计先于修复实现。
关联：ADR-0364。真实资产首次执行暴露了mock和配置测试未覆盖的生产缺陷。

## 证据与裁决

固定模型实际为三项Int64二维输入、名为`logits`的Float32三维输出、词表30,522、标准opset 11。
现有adapter却固定选择`last_hidden_state`，底层按名称索引输出导致panic；manifest虽声明opset范围，
开会话时没有检查实际opset。不能仅改fixture为假输出名、把panic视作正常拒绝，或跳过真实模型门禁。

## 实现细化

1. 公共producer/registry/session pool和Engine SPI保持；会话内核独立为`runtime_session`，
   tokenizer配置与张量元数据校验分别拆分。基于已固定的原生Rust绑定直接执行模型，
   不复制模型、不为取得tokenizer创建第二个推理会话、不重写ONNX文件或更换模型身份。
2. bundle完整身份验证后，从预算化成员读取构造Tokenizer和单一CPU Session；固定单会话线程配置，
   设置既有token上限和最长batch padding，词表ordinal验证继续执行。辅助配置解析错误使用稳定脱敏错误。
   pad token/id必须与tokenizer一致；special tokens须是有效字符串或完整属性对象，禁止错误字段静默忽略。
3. 会话创建后，在任何推理前校验实际输入的精确名称集合、Int64、rank 2、动态batch/token维度，
   以及声明输出的存在、Float32、rank 3、动态batch/token与固定词表维度；未知额外输入拒绝。
   实际标准opset必须存在且在manifest闭区间内。输出名来自已绑定manifest，不限定硬编码别名，
   不自动选择第一个输出，也不fallback到其他名称。多输出模型只选明确声明且已验证的一项。
4. 推理只使用安全`get`访问输出，复核本次batch/token/vocabulary实际shape及精确长度；错误返回Result，不panic。
   输入tokenizer每batch只编码一次，统计非padding token数；保持字节/token/batch/nonzero、deadline与RAII约束。
   输出调用已有safe Rust SPLADE后处理，包含所有logits有限性、mask及非零数检查；不另写较弱的后处理。
   内存估算增加pooling向量、mask和tokenizer batch所有权；不把声明配额计作原生分配硬限制。
5. 纯metadata测试独立覆盖名称/rank/type/维度/opset/词表错配；真实模型负例要求错误输出名和错误opset范围
   在producer构造时失败、返回稳定错误且父内存归零。健康fixture只声明实测`logits`/opset 11，
   新pipeline摘要必须随合同变化，不原地重签生产输入。
6. 同一真实batch用独立raw logits与参考后处理对拍全部ordinal/weight；单条与不同长度batch给定绝对容差2e-4，
   support集合必须精确一致，不能通过丢弃小权重放宽。继续执行真实Engine生命周期和原有资源/池回归。

本项不承诺任意模型/算子兼容、native调用中途取消、中文领域质量或RSS硬限制；这些门禁继续开放。
原有未经过真实模型验证的占位合同不作为兼容承诺。主线和ADR-0363已验证源码不随本分支修改。
