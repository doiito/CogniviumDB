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
