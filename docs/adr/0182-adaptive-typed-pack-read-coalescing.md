# ADR-0182：Typed Pack 自适应单 extent 读取

- 状态：Implemented；64 KiB 策略、完整性隔离、资源/收据门禁和持久虚拟 ext4 因果 A/B 已通过，物理 HDD 与双原生认证开放
- 日期：2026-09-15
- 前置：ADR-0165～0171、0181

## 测量问题

ADR-0181 的首轮 4096 行持久 ext4 消融显示，单个 256-candidate page 对 32 个可用 row group
产生 160 次 source/backend 调用。逐项收据证明每组固定为：statistics 1 次、typed projection pack
的 header/directory/value 3 次、authority metadata 1 次。x86-64 已选择 PCLMULQDQ CRC 内核，但
warm-cache P95 仍为 resident authority 的约 7.4～17 倍，说明当前首要问题是小块 I/O 分片，不是 CRC
吞吐。该报告保留为拒绝原型，不能用功能正确性替代 HDD 性能判断。

## 决策

`typed/read.rs` 增加两种可互换的 SelectiveV2 读取策略：

- 当完整 encoded typed pack 同时不超过 64 KiB、`max_read_extent_bytes` 和 `max_column_bytes` 时，先按
  完整 pack 大小取得一次 source-memory 准入，再执行一次 positioned read；从同一不可变 buffer 解析
  header、受校验的 directory 和目标 value entry，并只信任通过独立 extent 校验的目标值。
- 其他情况保持现有 fragmented 路径：header、directory tail 和目标 value 分别读取，避免为了一个窄列
  放大大 pack 的读取字节或内存。
- LegacyV1 本来就必须读取完整 pack，继续沿用原路径和兼容字节。

64 KiB 是首个冻结门槛，不从单次样本动态调参。它足以覆盖权威 tenant/kind 等窄投影，并限制最坏额外
读取量；是否扩大到 256 KiB～1 MiB 只能由目标物理 HDD 的 bytes-vs-seeks 消融决定。

## 完整性、资源与收据

SelectiveV2 的单 extent 路径必须校验 directory 自身的 CRC-32/ISO-HDLC，再校验目标 entry 的 offset/length、
schema、generation、field identity、独立 encoded/decoded CRC 与解压膨胀上限。虽然物理上多取了同一 pack
里的未请求字节，但这些字节不能扩大逻辑校验域：未请求 extent 损坏仍只由该字段读取或全文件 `verify`
发现，不能使健康字段不可用。LegacyV1 没有独立 extent 完整性边界，仍校验 descriptor 外层 CRC 后整包解码。
任何已请求校验域的错误都失败关闭，不重试 fragmented 路径掩盖损坏。

完整 pack buffer 使用现有 `ReadMemoryPool.source` 的父级 reservation，分配和 I/O 均发生在准入之后，函数
返回前释放。准入失败保持 `COLUMNAR_READ_MEMORY`，由外层既有策略决定是否降级，不可在内部无账本重试。

逻辑收据仍报告一次 directory decode 和一次 value decode；`pack_read_calls/bytes` 表示物理完整 pack 的
一次读取，source/backend 收据必须精确反映一次调用及完整 encoded bytes。fragmented 路径保持原收据语义。
新增 coalesced/fragmented group 与额外读取字节计数，便于以后按 workload 决策，而不是仅看 wall time。

## 模块化与扩展

- 策略选择和读取在 `typed/read_strategy.rs`，不继续扩大 `typed/read.rs`。
- `typed/read.rs` 只负责共通 descriptor、decode 与结果组合。
- 阈值是格式无关读取策略，不写入持久文件；未来可注册不同 read strategy，但同一输入必须产生相同规范结果。
- CRC runtime dispatch、page codec registry 和 `ByteSource`/positioned-read SPI 均保持独立，可在 x86-64、
  ARM64 和不同 I/O backend 上复用。

## 验证门禁

1. 64 KiB、64 KiB+1、`max_read_extent_bytes` 边界精确选择，checked overflow 失败关闭。
2. coalesced 与 fragmented 的 Raw/LZ4/Zstandard、null/字符串/整数结果逐项一致。
3. Legacy 外层 CRC、SelectiveV2 directory/目标 entry CRC、offset 和 schema identity 损坏均失败；未请求
   entry 损坏不污染健康字段，并由目标字段读取或全文件验证发现。
4. source 内存不足在第一次 read 前拒绝；成功、错误、deadline 和 unwind 后父子预算归零。
5. 现有 candidate/LocalStorage/Engine 分页 oracle、全 workspace、Clippy、架构/正式文档门禁通过。
6. 在同一持久文件系统重跑 ADR-0181 的三 codec×七 workload×30 对；必须降低 source calls，且以字节
   增量、P95/P99 和 95% 区间共同判断是否采用。

## 非完成声明

该策略只合并单个 typed pack 内部的碎片读取；statistics、typed pack、authority metadata 仍是三个独立
区域。跨区域布局需要新格式或独立 sidecar，不在本 ADR 中偷偷改变。真实 CMR/SMR HDD、cold/warm、QD
1/2/4、维护干扰和原生 ARM64 仍是独立硬门禁；共享 Virtual Disk 结果只能决定软件策略是否保留。
