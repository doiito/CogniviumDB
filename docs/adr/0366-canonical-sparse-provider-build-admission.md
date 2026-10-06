# ADR-0366：稀疏Provider构建配置的规范身份准入

日期：2026-10-06。状态：Accepted；先设计后实现。

ADR-0364真实推理修复后已执行到Engine构建，但完全相同的Provider配置被拒绝为不匹配。
原因是公开IndexBuildRequest持有JSON Value，其key序列化顺序与runtime的强类型结构序列化顺序不同；
现有require_provider_config比较原始bytes，因此正常公共API无法构建实际稀疏索引。

## 决策

- 运行配置仍必须通过严格typed解析并持有规范bytes，模型pipeline、resource设置及完整配置全部保持绑定。
- 构建/重开输入通过已加载的同一Provider SPI `validate`取得规范配置摘要；与runtime保存的规范摘要比较。
  不复制JSON规范化算法、不只比较模型字段、不接受未知/重复字段、不对原始Value摘要进行比较。
- Provider本身现有parse→typed validate→canonical serialize→BLAKE3为唯一规范实现；语义相同但字段顺序、
  空白不同的输入允许，任何有意义的字段改变继续拒绝。格式、pipeline及artifacts字节不改变。
- 准入使用可独立测试的内部函数；不构造原生模型即可验证规范序列化、Value重排序和空白等价，
  模型身份/资源参数漂移、未知/重复字段拒绝。真实Engine专项必须继续通过公开build API，不能换用测试私有入口。

该修复不关闭真实模型E2E的其他阶段、后续合并软件门禁、物理HDD或双原生性能。

## 实际构建后的资源准入细化（实现前）

规范身份修复后，真实构建正确触发`INDEX_QUERY_MEMORY`：原schema示例允许单posting extent最多1,000万条，
仅解码预约已超过6.4 GB，却给Provider查询子池512 MiB。该示例原本只是字段展示，但不能继续给用户一个
静态加载通过、任何非空读取都无法准入的组合；不以增加测试内存或关闭内存门禁解决。

Provider配置新增最小非空查询内存计划，复用现有唯一query memory公式（一个candidate和一个query term），
Engine静态配置验证检查该计划是否能装入query子池；超限在模型加载和开库前拒绝。
示例单extent约束收紧为32 MiB、1,024页、100,000 posting，索引总posting上限仍为1,000万，
查询子池512 MiB不变。真实fixture复用新示例；测试覆盖旧不可能组合的静态拒绝及新组合计划符合配额。
该最小准入不保证任意候选数、并发、全量scrub或native RSS；实际工作仍须逐次取得共享父预算。
