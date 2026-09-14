# ADR-0166：类型化列目录与字段 Extent 的独立校验和选择性读取

- 状态：Implemented（pack v2、选择性读取、兼容、损坏/资源门禁与虚拟持久盘 A/B）；物理 HDD 和双原生认证继续开放
- 日期：2026-09-14
- 前置：ADR-0044、0045、0114、0158、0165

## 问题

Columnar 3.2 的 typed projection pack 已把多个派生字段与物理行 ordinal 对齐，并为整包、目录声明和字段编码保存多层完整性信息。但 pack v1 的目录不能脱离 footer 独立认证，单字段读取必须把整个 pack 搬入内存、验证并解码全部字段。这会使一个窄谓词承担同组所有 typed 字段的 HDD 传输、内存准入和 CPU 解码成本，也无法用后端实际读取字节证明列裁剪生效。

选择性读取不能削弱 fail-closed 合同。请求字段的身份、范围和内容必须被独立认证；未请求字段损坏可以由当前窄读跳过，但后续读取该字段或显式全量 `verify()` 必须发现。外层文件摘要仍绑定完整不可变文件，字段级快速路径不能宣称完成了全文件验证。

## 决策

### 兼容格式

保持 Columnar 外层 3.2 和 optional typed pack codec identity 不变，由 typed pack 自身的版本字段演进：

- pack v1 继续可读，采用现有整包读取、footer 强摘要和逐字段完整校验；
- 新 writer 产出 pack v2；固定 64 字节 header 的末尾保留 `u32` 改为精确目录字节的 CRC；
- header CRC 继续覆盖 magic、version、row/field count、schema-set digest 和 directory length，目录 CRC 不纳入自身覆盖范围；
- directory entry 的 96 字节布局保持不变，继续绑定 schema ID/version/generation/digest、field ID/kind、绝对 offset/length、logical bytes、encoded CRC、decoded CRC 和强摘要前缀；
- pack footer 及整包强摘要保持不变，供完整打开、恢复校验和显式 `verify()` 使用。

版本解析只接受已知 v1/v2。v1 header 的末尾保留位必须为零；v2 必须等于目录 CRC。新 reader 不根据非零保留位猜测格式，旧 reader 仍因未知 pack 版本 fail closed 或把 optional 外层列交给权威回退路径。

### 两阶段选择性读取

单字段 API 对每个带 typed pack 的 row group 执行：

1. 读取固定 header，校验 source 边界、magic、版本、header CRC、row/field count 和目录长度硬上限；
2. v2 只补读目录尾部，校验目录 CRC、严格递增且唯一的字段 key、同 schema 身份一致性、schema-set digest、连续 extent 覆盖和所有 offset/length；
3. 目录中不存在所选 schema/field 时返回 `FallbackRequired`，不读取任何 value extent；
4. 找到字段后只读取该 entry 的精确 value extent，校验 encoded CRC、强摘要前缀、inner encoding、row count/kind/logical bytes 和 decoded CRC；
5. 返回的 decoded 值持有其独立内存 reservation，直到结果释放；source buffer reservation 在每次读取结束后立即释放；
6. v1 走明确计量的 legacy full-pack 路径，保持已有文件兼容性。

v2 窄读不读取 pack footer，也不重算外层 descriptor CRC；其信任链是：已经打开的不可变文件/manifest binding、独立 header+directory CRC、目标 extent 的 CRC 与强摘要前缀、inner encoded/decoded 校验。未请求 extent 的损坏不影响目标字段返回；显式全量验证仍重算外层 CRC、pack footer 强摘要及所有字段。

### 预算和收据

所有目录乘加、物理 offset 和字段 range 使用 checked arithmetic，并同时受 `max_column_bytes`、最大字段数和 row count 限制。目录解析只分配有界 entry 数组。目标字段的 decode reservation 按该字段的 row slots、logical value bytes 最坏放大和 decoded column 元数据单独计算，不再按整包所有字段计费。

`TypedColumnReadReceipt` 分别报告：

- header/directory 的逻辑读取 calls/bytes；
- 目标 value extent 的逻辑读取 calls/bytes；
- v1 legacy full-pack groups/bytes；
- typed 读取聚合 calls/bytes、decode 最大准入和底层 source/resident/backend receipts。

逻辑收据不能替代 backend receipt。性能门禁必须从非 resident、文件支持的 `ByteSource` 证明实际后端没有读取未请求 extent；内存 source 只用于正确性，不作为 HDD I/O 证据。

### 失败语义

- header、v2 目录、目标 extent、目标 inner encoding 任一损坏：`TYPED_COLUMN_CORRUPT`；
- source 越界/短读经 columnar 边界映射为稳定 corruption 或 I/O 错误；
- 内存准入失败保持可重试 `COLUMNAR_READ_MEMORY`，并且准入失败前不得发起对应 value I/O；
- 目录无目标字段、旧 Columnar 格式或无 typed pack：显式 `FallbackRequired`；
- 已找到目标字段后身份、kind 或长度不一致不能静默 fallback。

## 模块边界

- `typed/format.rs`：pack v1/v2 编解码、独立目录模型、单 extent 校验和 decode bound；
- `typed/read.rs`：两阶段 source I/O、版本路由、selection、reservation 生命周期和收据；
- `source.rs`：可复用的 observed prefix read，避免文件后端重复读取 header；
- `format_v3.rs`：只负责外层完整打开和 authority/typed 一致性，不承载窄读算法。

每个文件继续以 3,000 行为硬审查阈值；若 `typed/format.rs` 接近阈值，目录和 pack envelope 必须进一步拆分，不能重新堆回 `format_v3.rs`。

## 验证门禁

1. golden/兼容：v2 deterministic bytes、v1 全读兼容、旧 Columnar fallback；x86-64/ARM64 编码完全一致。
2. 损坏矩阵：header、目录 CRC、非规范 key、schema identity、offset/length、请求 extent CRC/digest/decoded CRC、footer/外层摘要分别注入损坏。
3. 隔离语义：损坏未请求 extent 时目标字段窄读成功，而完整 `verify()` 必须失败；请求损坏 extent 必须 fail closed。
4. 资源：目录和字段读取分别先准入后 I/O；成功、失败和 result drop 后所有 source/decode reservation 归零。
5. 文件 I/O：在仓库所在持久文件系统使用 counting file source，证明后端读取字节等于 header、目录尾部和目标 extent，不读取其他 value/footer；不得在 `/tmp` 形成性能结论。
6. 性能 A/B：至少 30 对交替样本比较 v1 整包与 v2 单字段，保存 wall/CPU、后端 calls/bytes、字段宽度和冷热条件；只有字段裁剪稳定降低 I/O 且未恶化尾延迟时作为默认路径。
7. 双架构：portable scalar 是格式 authority；CRC 共通运行时派发可使用 x86-64/ARM64 硬件加速。两种架构必须各自原生通过正确性和性能门禁；交叉编译/QEMU 仅诊断。

## 不在本决策内

本决策不直接实现 typed predicate registry、统计剪枝、跨 Base/Run/memtable 的 MVCC winner merge、字段分页压缩、Direct I/O 或 `io_uring`。这些能力复用本 ADR 的独立目录/extent 合同，分别设计、A/B 和启用，不能因为字段级读取完成而宣称完整 typed property query 已完成。
