# 分区数据自描述 ReadPlan 验证

## 结论

format 1.3分区数据文件不再依赖进程内构建对象才能安全打开。固定256字节header minor 1在CRC保护范围内保存
`maximum_records_per_page`、`maximum_tenant_bytes`和`maximum_resource_id_bytes`；`PartitionDataReadPlan`
仅从range source、实际文件长度和codec registry重建查询所需identity、summary与保守内存上界。

## 已验证边界

- 非空文件三个read-shape字段必须非零，且记录数、字符串长度受既有硬上限约束；空文件三项必须全零；
- BuildPlan把writer实际观测最大值逐字段绑定到header，验证时拒绝任何plan/header漂移；
- header逐bit损坏矩阵覆盖新增字段、版本、reserved区域和CRC，新的跨架构header golden为
  `7b83941e9b3f46e95876c2f8dabd8941c759597b2c235c602ab349a98bd42bc8`；
- ReadPlan重开真实Zstandard多页文件，identity、summary和长度与BuildPlan完全一致；source少1字节及codec未注册均失败关闭；
- read memory用checked算术覆盖最大page/codec workspace、最大记录owner、tenant、Resource ID和representation，retained为零；
- `PartitionDataExtentReader`内部改持ReadPlan；兼容构建路径会先复核BuildPlan与自描述ReadPlan完全一致，重启路径可直接
  `open_self_describing`。

复合spool与六文件generation因其摘要绑定数据header而同步更新golden；当前paged-vector测试为201项通过、2项按约定
忽略，另有3项显式持久介质测试未冒充本次正确性证据。

## 尚未完成

FP32精排、Partition Directory和Point Route的自描述打开已由ADR-0317完成；Provider/Engine format 1.3 open、scrub、
external build及完整数据库backup/restore生命周期已由ADR-0319、0321、0322关闭。非功能门禁完成前版本硬闸保持关闭。
