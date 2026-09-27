# 分区双表示四文件Generation验证记录

日期：2026-09-28
状态：FP32/量化data、Point Route与Partition Directory同代际流水线 complete；跨文件FullArtifact与查询未完成

## 已交付

- `partition_generation`为独立组合模块，拆分为规范计划、双range source、seekable directory emitter和
  Store-owned pipeline；具体量化算法、page codec、目录树及artifact store均通过既有端口注入。
- `PartitionDataRangeCursor`按物理offset顺序语义解码，每次最多保留一个look-ahead页；它重新验证文件header、
  每页wire/CRC/codec、全局typed tuple顺序、record/page/tenant/partition计数、pages digest、locality-layout
  digest及完整文件digest，再按`(tenant, partition)`产生连续range。
- FP32与量化游标严格锁步；partition key、record count、流长度及最终全局layout任一不一致均失败关闭。两种
  表示可有完全不同的页数和page边界，不依赖逐页对应。
- 目录seekable emitter直接把锁步range送入既有stream writer，不收集全量partition。目录scratch完成structural
  scrub后通过强摘要verified-copy成为final，再次重开和scrub；两个收据必须逐字段一致，成功后删除scratch。
- 规范计划在source消费前冻结四个final、复合/route/directory scratch阶段、真实共存峰值和双range cursor+
  directory writer内存峰值。实际scratch bytes/entries由pipeline receipt复核。
- 正式receipt保留两次data语义验证、两次directory scrub和四文件元数据。当前层明确只提供
  `EmittedStructural`证据，不将构建期交叉验证冒充发布后`FullArtifact`。

## 自动化证据

非空持久workspace使用128条记录、2个tenant、4个非空partition；FP32 256维authority与32-byte量化码采用
不同codec且产生不同page count。测试验证四个final原子发布、目录4个range与128条记录守恒、两份data完整
覆盖、scratch写删守恒及计划峰值。空输入生成四个规范空文件和零range目录。

四文件digest按固定文件序拼接后的跨架构golden为：

```text
87238d55a45e10f39e98126219b5085f1204311468ef3aebd00990e02bff3d3f
```

测试专用透明workspace装饰器从成功路径自动发现全部真实workspace调用，在每个调用前分别注入Error、panic和
独立进程退出。每个边界均验证失败generation不可见、Store重开可协调私有staging，并以同generation完成健康
重试。外层Store fsync/rename仍由共通发布内核故障矩阵覆盖。

当前paged-vector库完整测试为188项通过、2项库内介质测试显式忽略；另有3项持久介质性能测试仅在提供持久
测试根时运行。strict Clippy、ARM64交叉编译及正式文档/架构门禁在提交前复核。

## 未完成边界

下一步须把partition model final纳入同一generation，并从发布后的四文件实现directory↔双data range、首页CRC、
Point Route↔FP32逐ID双向覆盖的`FullArtifact` scrub。之后接入partition probe、量化range extent扫描、FP32局部
精排、overlay及Engine生命周期。百万级RSS、原生x86-64/ARM64互产互读和独占物理HDD cold/warm/mixed门禁
未关闭前，format 1.3仍不可发布。
