# 分区局部向量数据页wire验证记录

日期：2026-09-28
状态：通用record/page wire complete；文件计划、writer/reader与format 1.3组合producer未完成

## 已交付

- 独立`partition_data`模块定义`Fp32Authority`和`QuantizedCandidate`两种representation；算法私有量化语义
  不进入存储page codec，表示宽度由受验证identity固定。
- typed key完整保存tenant、数值partition ordinal、16字节locality key和Resource ID；page只容纳一个
  tenant/partition，按完整tuple严格递增，重复或逆序一律拒绝。
- 每条decoded record规范编码locality key、Resource ID长度、source commit、固定宽表示和Resource ID原字节；
  FP32使用little-endian bits并拒绝NaN/Infinity，解码helper逐bit恢复。
- 128字节固定page前缀加tenant、首末Resource ID fence，绑定版本、representation、dimension、partition、
  record count、first ordinal、next offset、decoded/encoded长度、首末locality key及codec ID/version。
- header CRC、encoded CRC和decoded CRC覆盖三个独立完整性层；reader还验证全零reserved、精确EOF、fence、
  调用方预期offset/ordinal和identity。伪造record count先按最小record尺寸拒绝，不触发超大记录数组预留。
- Raw、LZ4-fast和Zstandard-level-1统一通过共享`PageCodecRuntime`扩展点；codec最坏输出先受page上限约束，
  只有encoded payload严格小于decoded payload时才保留压缩，否则生成唯一Raw表示。解码同时执行16 KiB～
  4 MiB绝对上限和1～4096显式最大膨胀倍率。

## 自动验证

10项定向测试覆盖Raw FP32逐bit往返、两种内置压缩codec、不可获益时Raw回退、跨tenant/partition、重复、
错误表示宽度、非有限FP32、空页、错误identity/offset/ordinal、截断/尾随、伪造count和独立fence/decoded
checksum。Raw规范页的每一个bit位置均逐一翻转并确认失败关闭。跨x86-64/ARM64固定fixture页BLAKE3为：

```text
0d83a3925fd36c47d18a6cfe2dd0c4833bbd8aa9f92aa77c1b22698cccf330a0
```

当前paged-vector库完整测试为162项通过、2项库内介质测试显式忽略；另有3项持久介质性能测试仅在提供
持久测试根时运行。strict Clippy通过。双架构交叉编译与正式文档/架构门禁在提交前复核。

## 未完成边界

该结果只证明page wire，不表示format 1.3可构建或查询。下一阶段仍须实现256字节文件header、精确容量/
内存计划、有界流式封页、source重放一致性、写后顺序scrub、量化表示provider端口，以及从page observation
单遍派生partition-directory和point-route。两个数据文件的record/layout一致性、FP32 locator反向证明、
查询extent扫描、故障注入和持久HDD性能门禁完成前，版本硬闸继续拒绝1.3发布。
