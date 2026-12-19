# Storage Lower-Bound Range Page 验证记录

- 日期：2026-09-14
- 设计：ADR-0158
- 状态：lower-bound cursor、MVCC range merge、LocalStorage bounded page、固定head调度选择和请求级I/O receipt已实现；自动调度worker、物理HDD与原生ARM64认证未完成

## 实现边界

Columnar eager/lazy cursor通过row-group `max_id`目录执行lower-bound，只解析首个候选group及其后续group；
首组保留全部boundary ID版本。Delta固定snapshot直接从持久AVL的`(lower_id, CommitSeq(0))`开始，不复制集合。
Base、Run和Delta随后执行稳定k-way merge，在选出snapshot winner之后应用exclusive `after`，因此tombstone、
更新、删除后重建和类型变化不会使旧版本复活。

Storage SPI公开半开`[lower_inclusive, upper_exclusive)`分页。LocalStorage同时强制Provider配置上限与调用方
rows/materialized-bytes/deadline预算；lazy row在payload allocation前完成checked byte admission，错误不返回
部分page。materialized batch以所有权移动为API row，不重复复制payload。页恰好填满时返回最后ID作为
`next_after`；如果它也是范围内最后一行，下一次请求允许返回空终页。

本变更不修改Manifest、Columnar、Run或payload page持久格式，不改变CRC多项式、codec identity、压缩默认值、
extent策略或I/O backend。现有portable/hardware自检CRC和版本化codec路径保持原样。

## 自动化证据

定向门禁覆盖：

- lower位于首、中、末group以及范围外时，eager/lazy结果与全扫描oracle一致；同一ID跨group的所有版本保留；
- 从最后group开始只读取该group metadata，并只物化命中payload；
- Delta lower-bound只访问AVL搜索路径并保留boundary版本；
- base+delta旧/新snapshot、update、delete、半开upper和exclusive after与独立期望一致；
- LocalStorage跨Base、Run、Delta按两页读取，无重复或漏行，旧snapshot仍返回旧winner；
- 无效range/cursor、零或超配置rows/bytes、过期deadline和少1 byte均失败且不产生部分成功；
- Storage provider未实现新能力时返回稳定`UNSUPPORTED_STORAGE_OPERATION`，保持SPI兼容。

执行入口：

~~~text
cargo test -p cognivium-storage-api -p cognivium-storage-columnar \
  -p cognivium-storage-delta -p cognivium-storage-local --lib

cargo clippy -p cognivium-storage-api -p cognivium-storage-columnar \
  -p cognivium-storage-delta -p cognivium-storage-local --all-targets -- -D warnings
~~~

## 尚未关闭的硬门禁

- 为每次range operation提供不受并发污染的source/group/logical-byte/backend/device-I/O receipt；
- pending schedule已按domain/due范围分页并完成固定head Ledger复核；自动worker、并发skip、退避和逐操作收据仍待完成；
- 真实CMR/SMR机械盘cold/warm、1/4/16并发、前台与维护混合干扰、P95/P99及长期债务；
- 当前提交原生x86-64与ARM64的同格式、同结果、corruption和E2E矩阵；
- 只有上述profile证明端到端收益，才调整extent/压缩默认值或启用新的SIMD、Direct I/O、`io_uring`路径。

当前`${PERSISTENT_DIR}`为持久ext4但leaf报告Virtual Disk；本记录不把它称为物理HDD认证，也不使用`/tmp`/tmpfs
数据裁决存储性能。
