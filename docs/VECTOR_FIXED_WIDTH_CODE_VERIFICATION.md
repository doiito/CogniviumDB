# 固定宽向量码模型端口验证记录

日期：2026-09-28
状态：provider-neutral SPI、RaBitQ 4/7-bit adapter、locality量化source及五文件组合producer complete

## 已交付合同

- `FixedWidthVectorCodeModel`是独立、对象安全且可选的量化模型能力。shape绑定完整量化spec、padded dimension、
  非零固定码宽及规范小写BLAKE3模型摘要；所有可能失败的shape推导返回`Result`，不以内部panic跨越SPI。
- `encode_code`只写调用方提供的精确长度buffer。每条码包含直接估计所需的全部provider私有因子，存储层仅按
  opaque bytes保存，不解析算法字段，也不为每个向量嵌套另一层page header。
- `encode_memory`显式报告单记录生产的peak/retained；locality数据planner把peak计入完整writer计划并拒绝非零
  retained。共享模型常驻内存由组合根单独记账，避免遗漏或重复收费。
- `estimate_code`复用模型级prepared query，逐条先消耗candidate budget，并校验provider、format、dimension、
  metric和模型摘要；码长度、query模型或预算不匹配均失败关闭。
- Extended RaBitQ 4/7-bit adapter复用现有规范化、确定性旋转、位平面编码、误差估计以及portable/Auto查询内核。
  固定码由bitplanes和三个little-endian有限FP32因子组成；候选结果仍必须回到FP32 authority精排。

## 自动化证据

- 4-bit与7-bit对同一共享模型分别逐向量调用固定码端口，并与原强校验provider page的record逐字节比较；所有
  record及直接估计结果完全相等。固定码串的跨架构BLAKE3为：

```text
4-bit d6c36753ffa23617a28e86f080a7732042cca3c272325a4e19dc07fa6e63a979
7-bit aebf14d9dcaa3b2f927936c52baf256d63e7c6a32dc278391eff6d3b1851fb8f
```

- 测试覆盖错误输出宽度、零candidate预算、跨模型prepared query、规范摘要、encode内存和两种bit width。
- 真实64维verified locality run分别生成FP32 authority与量化候选计划；两边tuple layout摘要及record/tenant/
  partition计数一致，量化final再由独立`ArtifactByteSource`完成全部CRC、摘要、顺序和EOF语义复核。
- `cognivium-index-api` 37项、`cognivium-vector-rabitq` 25项通过；paged-vector完整结果及双架构门禁记录见
  [分区数据页与文件验证](VECTOR_PARTITION_DATA_PAGE_VERIFICATION.md)。

## 未完成边界

该端口和五文件组合producer已关闭量化算法到通用data final、partition model及partition directory的边界，但不表示format 1.3
可发布。发布后跨文件FullArtifact scrub已由ADR-0314完成；查询仍须实现按partition读取码range并用FP32
authority精排，并通过领域Recall、原生ARM64和物理HDD cold/warm/mixed门禁。在这些条件关闭前不会默认激活。
