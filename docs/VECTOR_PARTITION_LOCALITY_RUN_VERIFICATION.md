# 向量分区Locality Run验证记录

日期：2026-09-28
状态：wire/shape/共享Artifact Sort/typed多轮外排 complete；format 1.3 producer未完成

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
- key/value BLAKE3 golden冻结跨x86-64/ARM64 wire语义。

## 自动验证

10项定向测试覆盖typed/wire顺序、UTF-8前缀、ordinal数值序、FP32逐bit round-trip、key/value互绑、
全字节损坏、非有限值、same-record最大值、精确总字节、verified run cursor、policy/identity/assignment/
shape边界及跨架构golden。1,000条乱序typed记录在每run最多7条、fan-in=3下产生143个初始run并完成
5轮归并，最终typed顺序与内存oracle一致；负例覆盖跨初始run重复、冻结shape漂移、错误identity与规范
空输入。点路由原有10,000条、137-run、5-pass持久workspace发布E2E保持通过。strict Clippy、ARM64
纯Rust交叉编译、架构与正式文档门禁通过。

## 未完成边界

该结果不表示format 1.3可用。共享Artifact-workspace External Sort内核及locality多run/多pass外排
已经完成；下一步实现partition assignment source、分区封页的FP32/量化双数据发射、partition-directory/
point-route联动、跨文件scrub和完整故障矩阵。ADR-0303版本硬闸继续关闭。
