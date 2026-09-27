# 向量分区Locality Run验证记录

日期：2026-09-28
状态：wire/shape/verified cursor complete；共享Artifact Sort与format 1.3 producer未完成

## 已交付

- 类型化`PartitionLocalityRecord`与严格tuple key：tenant、数值partition ordinal、16字节locality、
  resource ID；字节排序与typed排序一致。
- 固定64字节value header、source commit、FP32 little-endian bits、完整key BLAKE3绑定与value CRC；
  有效key/value互换、任一字节损坏、非有限向量、错误dimension/partition均失败关闭。
- `PartitionLocalityShape`精确累计记录及tenant/ID字节，使用同一记录的最大tuple；可重现External Sort
  `SourceShape`，并限制单字段、总字节、dimension和partition_count。
- sort plan固定Reject重复与Raw run；verified cursor重开run header/footer/block后才产生类型化记录。
- key/value BLAKE3 golden冻结跨x86-64/ARM64 wire语义。

## 自动验证

7项定向测试覆盖typed/wire顺序、UTF-8前缀、ordinal数值序、FP32逐bit round-trip、key/value互绑、
全字节损坏、非有限值、same-record最大值、精确总字节、verified run cursor、policy/identity/assignment/
shape边界及跨架构golden。strict Clippy、ARM64纯Rust交叉编译、架构与正式文档门禁通过。

## 未完成边界

该结果不表示format 1.3可用。下一步必须先抽取共享Artifact-workspace External Sort内核并证明现有
point-route输出不变，再实现partition assignment source、locality多run/多pass外排、分区封页的FP32/
量化双数据发射、partition-directory/point-route联动、跨文件scrub和完整故障矩阵。ADR-0303版本硬闸
继续关闭。
