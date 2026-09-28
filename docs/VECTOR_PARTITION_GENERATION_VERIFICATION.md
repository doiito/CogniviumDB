# 分区双模型与双表示六文件Generation验证记录

日期：2026-09-28
状态：partition/quantization model、FP32/量化data、Point Route与Partition Directory同代际流水线及发布后FullArtifact complete；查询未完成

## 已交付

- `PartitionModelFilePlan`冻结provider identity/spec/shape、完整规范文件summary及artifact retained/64 KiB验证
  窗口内存。完整模型文件BLAKE3成为两份data、Point Route和Partition Directory的共同模型身份；私有artifact
  digest只用于provider模型shape，两者不可互换。
- `partition_generation`为独立组合模块，拆分为规范计划、双range source、seekable directory emitter和
  Store-owned pipeline；具体量化算法、page codec、目录树及artifact store均通过既有端口注入。
- `PartitionDataRangeCursor`按物理offset顺序语义解码，每次最多保留一个look-ahead页；它重新验证文件header、
  每页wire/CRC/codec、全局typed tuple顺序、record/page/tenant/partition计数、pages digest、locality-layout
  digest及完整文件digest，再按`(tenant, partition)`产生连续range。
- FP32与量化游标严格锁步；partition key、record count、流长度及最终全局layout任一不一致均失败关闭。两种
  表示可有完全不同的页数和page边界，不依赖逐页对应。
- 目录seekable emitter直接把锁步range送入既有stream writer，不收集全量partition。目录scratch完成structural
  scrub后通过强摘要verified-copy成为final，再次重开和scrub；两个收据必须逐字段一致，成功后删除scratch。
- 规范计划在source消费前冻结六个final、`双model + 复合/route`、directory scratch、真实共存峰值和双range
  cursor + directory writer内存峰值。双模型artifact/runtime retained内存与每个后续阶段相加；实际scratch
  bytes/entries由pipeline receipt复核。
- 正式receipt保留双模型完整readback、两次data语义验证、两次directory scrub和六文件元数据。当前层明确只提供
  `EmittedStructural`证据，不将构建期交叉验证冒充发布后`FullArtifact`；后者由ADR-0314从已发布snapshot独立完成。

## 自动化证据

非空持久workspace使用128条记录、2个tenant、4个非空partition；FP32 256维authority与140-byte量化码采用
不同codec且产生不同page count。测试验证双模型与四个派生final原子发布、目录4个range与128条记录守恒、两份
data完整覆盖、scratch写删守恒及计划峰值。空输入生成六个规范文件和零range目录。

六文件digest按`partition-model/quantization-model/FP32/quantized/point-route/directory`固定顺序拼接后的跨架构golden为：

```text
25e3bba3f18c7a5596976393b08ff01a6ad2cd59c56701fccc2836087ea79385
```

测试专用透明workspace装饰器从成功路径自动发现全部真实workspace调用，在每个调用前分别注入Error、panic和
独立进程退出。每个边界均验证失败generation不可见、Store重开可协调私有staging，并以同generation完成健康
重试。外层Store fsync/rename仍由共通发布内核故障矩阵覆盖。

当前paged-vector库完整测试为196项通过、2项库内介质测试显式忽略；另有3项持久介质性能测试仅在提供持久
测试根时运行。strict Clippy、ARM64交叉编译及正式文档/架构门禁在提交前复核。

## 未完成边界

ADR-0314/0315已从发布后的六文件完成directory↔双data range、首页CRC、Point Route↔FP32逐ID双向覆盖及两个registry/
config模型身份的`FullArtifact` scrub。下一步接入partition probe、量化range extent扫描、FP32局部
精排与overlay已由ADR-0315接入；Engine生命周期仍开放。百万级RSS、原生x86-64/ARM64互产互读和独占物理HDD cold/warm/mixed门禁
未关闭前，format 1.3仍不可发布。
