# 分区局部向量数据页与文件验证记录

日期：2026-09-28
状态：record/page/file wire、精确计划、writer、顺序语义readback、locality双表示source及四文件组合producer complete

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
- 256字节文件header绑定page identity、目标页、请求codec、partition/representation model摘要、
  representation-independent locality layout摘要、精确record/page/tenant/非空partition/file计数和完整
  page-region BLAKE3；header CRC与全零reserved覆盖其余字节，空文件有唯一表示。
- planner从可重放source按真实partition边界执行与writer相同的封页和codec决策，冻结精确final bytes、shape、
  page/layout摘要和零retained内存上界；workspace计划为零scratch、一个精确final。writer第二次重放逐项比较
  全部shape和摘要，source数量、顺序、表示或内容漂移均使私有输出失败。
- final写出后通过`ArtifactByteSource`按物理offset重开，逐页复核offset/ordinal链、全部CRC、全局tuple顺序、
  tenant/partition连续性、layout/page/file摘要和精确EOF。readback只保留一页及上一typed key；codec session
  内存由共享runtime预算独立承担。
- verified locality External Sort run现在直接提供可重放FP32 source；固定宽量化source从同一run逐条调用已打开
  model，不嵌套provider page。两种source均支持唯一空输入，计划冻结并复核source的零retained编码瞬时内存。
- 真实64维locality run经排序后分别规划FP32和RaBitQ候选文件，证明两边locality layout摘要以及record、tenant、
  非空partition计数一致；量化文件完成发射和全文件语义readback。
- 可选页observer在最终writer编码时零复制借用本页records，并接收真实offset、长度、header CRC及页内ordinal；
  所有页通过冻结plan复核后只调用一次finish。页级或finish错误使emission保持未完成，空文件只finish不观察页。

## 自动验证

16项定向测试覆盖Raw FP32逐bit往返、两种内置压缩codec、不可获益时Raw回退、跨tenant/partition、重复、
错误表示宽度、非有限FP32、空页、错误identity/offset/ordinal、截断/尾随、伪造count和独立fence/decoded
checksum；另覆盖空文件、93-record/3-partition多页精确计划、二次source漂移、伪造内存计划、数据区损坏及
持久`LocalArtifactStore`原子发布/重开。Raw规范页与文件header的每一个bit位置均逐一翻转并确认失败关闭。
跨x86-64/ARM64固定fixture页和文件header BLAKE3分别为：

```text
0d83a3925fd36c47d18a6cfe2dd0c4833bbd8aa9f92aa77c1b22698cccf330a0
5c4dfdc7f6430043fe7e1902930f36935479d910ba171ac956d99b6a1133b0b0
```

当前paged-vector库完整测试为192项通过、2项库内介质测试显式忽略；另有3项持久介质性能测试仅在提供
持久测试根时运行。strict Clippy通过。双架构交叉编译与正式文档/架构门禁在提交前复核。

## 未完成边界

两个representation现已与partition/quantization model进入同一Store-owned六文件generation，并由有界双range cursor流式构造partition
directory；详见[六文件Generation验证](VECTOR_PARTITION_GENERATION_VERIFICATION.md)。这仍不表示format 1.3
可查询。模型final和发布后双向FullArtifact scrub已由ADR-0313/0314完成；下一步接入partition probe、量化range扫描、FP32
局部精排、overlay和物理HDD门禁。在这些门禁关闭前，版本硬闸继续拒绝1.3发布。
