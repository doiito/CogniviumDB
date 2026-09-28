# 向量分区Locality Run验证记录

日期：2026-09-28
状态：wire/shape/共享Artifact Sort/typed多轮外排/assignment adapter与format 1.3 external producer complete

## 已交付

- 类型化`PartitionLocalityRecord`与严格tuple key：tenant、数值partition ordinal、16字节locality、
  resource ID；字节排序与typed排序一致。
- 固定64字节value header、source commit、FP32 little-endian bits、完整key BLAKE3绑定与value CRC；
  有效key/value互换、任一字节损坏、非有限向量、错误dimension/partition均失败关闭。
- `PartitionLocalityShape`精确累计记录及tenant/ID字节，使用同一记录的最大tuple；可重现External Sort
  `SourceShape`，并限制单字段、总字节、dimension和partition_count。
- sort plan固定Reject重复与Raw run；verified cursor重开run header/footer/block后才产生类型化记录。
- 算法无关的私有`artifact_sort`内核统一承担owned-memory分块、Store-owned scratch落盘、固定fan-in
  最小堆归并、跨run重复拒绝、run重开验证、输入回收及实际scratch峰值；point-route与locality只保留
  各自typed source adapter、wire codec、plan门禁、稳定错误域与最终run wrapper。
- locality生产排序入口在读取source前验证identity/shape/plan，支持空输入，并返回typed verified cursor与
  source/run/pass/scratch收据；最终run仍由调用方显式管理生命周期。
- 增量shape accumulator与batch helper共享一套checked累计；authority profiler只驻留当前记录，验证
  typed ID、dimension、有限FP32及严格`(tenant, resource ID)`顺序。assignment source在首读前绑定模型
  verify/spec/model shape、冻结locality shape与identity，沿调用方共享预算逐条产生assignment并直接喂给
  locality sort，不构造全量assigned集合。
- `PartitionLocalityAuthorityFactory`为内存与磁盘authority提供同一可重开端口；规范训练计划绑定provider
  identity、完整spec、精确vector shape和provider内存估算。训练provider每次visit都获得新cursor并复核
  count/order/vector，训练产物必须匹配计划。组合helper再重开来源完成profile及assignment，并从精确shape
  构造SortPlan；Reject/Raw由领域层覆盖，调用方只能配置资源策略。
- key/value BLAKE3 golden冻结跨x86-64/ARM64 wire语义。

## 自动验证

12项定向测试覆盖typed/wire顺序、UTF-8前缀、ordinal数值序、FP32逐bit round-trip、key/value互绑、
全字节损坏、非有限值、same-record最大值、精确总字节、verified run cursor、policy/identity/assignment/
shape边界及跨架构golden。1,000条乱序typed记录在每run最多7条、fan-in=3下产生143个初始run并完成
5轮归并，最终typed顺序与内存oracle一致；负例覆盖跨初始run重复、冻结shape漂移、错误identity与规范
空输入。点路由原有10,000条、137-run、5-pass持久workspace发布E2E保持通过。strict Clippy、ARM64
纯Rust交叉编译、架构与正式文档门禁通过。另以真实portable centroid provider完成三条FP32 authority的
训练、模型打开、预算化assignment、3-run/2-pass sort与typed cursor回读，并证明增量shape与batch shape
完全相同、逆序authority及篡改训练内存计划失败关闭。

## 集成结果与未完成边界

最终merge run现已作为唯一可重放FP32 authority接入训练、profile和assignment；同一locality run驱动FP32与量化
数据发射，并联动生成partition directory、point route及双模型共六个final。实际shape建立精确计划并证明不超过
读取source前的保守准入；成功后locality scratch归零。更新/重复/删除与空authority均通过真实Store发布、重开和查询。

该结果仍不表示format 1.3已经正式激活。完整数据库backup/restore已由ADR-0322关闭，完整软件组合故障矩阵已由
ADR-0324关闭；原生ARM64互产互读、物理HDD性能与长期RSS证据尚未关闭，`preferred_format`及旧开发格式分支保持
ADR-0320硬闸。
