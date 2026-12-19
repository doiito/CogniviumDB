# ADR-0040：文件后端的 Delta Run envelope 输出

状态：Implemented
日期：2026-09-09

## 背景

ADR-0039 已为 Columnar Base 建立 `Read + Write + Seek` sink 和本地 RAII staged publisher，但 Delta Run v1 仍先在内存完成整个 inner Columnar segment，再复制到外层 envelope Vec。freeze、tiered compaction 和 checkpoint residual run 随 output bytes保留 inner、outer、read-back及 reader副本，最大 compaction output仍会主导 RSS。

Run 的 outer header必须声明 coverage、level、row count和 inner length，outer footer又覆盖最终 header与 inner bytes，因此不能在未知长度时一次性顺序写完。另起临时 inner 文件会增加空间放大与第二次拷贝，也破坏 ADR-0039 的单制品原子生命周期。

## 决策

### 1. 逻辑 segment region

`SortedSegmentEncoder` 增加显式 region start构造器。sink 在构造时必须恰好已有 `region_start` bytes，encoder记录的 block/directory offsets、segment length和所有内部校验均相对该 region；seek 与 hash时通过 checked addition映射为物理 offset。默认构造仍要求空 sink、start=0，现有 API 与 Columnar v2 bytes不变。

region 不是任意覆盖接口：encoder只能追加到 sink 当前末尾，不能在已有尾部中插入；finish 后 sink位于 region末端。非零 region、offset overflow、短读写和非法初始长度 fail closed。测试必须证明同一 inner rows在 offset 0 与 72 的逻辑 region逐字节一致。

### 2. SortedRunEncoder

`storage-delta` 提供可复用 `SortedRunEncoder<S>`：

1. 验证 `coverage_start <= coverage_end`、start非零和 level上限；
2. 在空 sink写入固定 72-byte outer header占位，然后以 region start 72创建 Columnar encoder；
3. 每个 push在交给 inner encoder前验证 row commit位于 coverage内，因此不需要持有全量 rows再做 coverage扫描；
4. inner finish返回 sink、row/group/buffer/integrity统计；
5. 回填 outer header，以固定 scratch buffer读取 `[0, outer_footer_offset)` 生成外层 BLAKE3，追加 52-byte footer；同一遍/增量计算最终 Run 的 Manifest BLAKE3和 CRC；
6. 返回 sink和包含 input/output/buffer/integrity的 `RunEncodeStats`。

memory convenience API、freeze、compaction与residual path全部调用该 encoder，确保 Run v1 golden bytes没有第二套实现。Compaction保留现有 k-way cursor与逐 row coverage验证，只把 output sink泛型化；expected input rows/bytes和实际 output rows必须一致。

### 3. 本地发布流程

freeze/compaction在 generation/name确定后先创建 `StagedImmutable`，直接编码并执行两阶段 space admission：

- 构建前按最大 Run bytes以及 staged/final瞬时两个目录项预留；
- 构建后 staged bytes已在目录用量中，只预留 final hard-link瞬时目录项与 Manifest headroom；
- active run bytes与compaction output限制使用实际统计复核，超限时 Drop删除 staged，不切换 Manifest；
- commit 后只读取一份最终 bytes，和 encoder返回的 length/BLAKE3/CRC对拍，再 move进 `ImmutableRun`，不 clone constructed/read-back Vec。

checkpoint residual同样流式遍历 crossing run中 target之后的有序 rows；不得先构造 `Vec<PhysicalRow>`。后续 Manifest publish失败时已完成文件按现有 orphan协调回收。

### 4. 可移植性与 I/O backend

所有 outer/inner整数仍显式 little-endian；region arithmetic使用 checked `u64/usize`转换，不持久化指针、padding或 CPU feature。x86-64与ARM64必须生成相同 Run digest，并继续执行双向 backup interchange。

首版继续使用同步可寻址 I/O。Run envelope只有一次 writer、两次短 header patch和有界顺序 checksum pass，不足以证明 `io_uring` 有收益；异步 backend仍受 ADR-0031的真实 HDD/NVMe、故障取消和至少 10%收益门槛约束。

## 验收门禁

1. memory/file sink在空、单/多 group、freeze、4-way/多层 compaction和residual run上逐字节一致，既有 Run golden digest不变。
2. coverage外 row在写入时失败；失败 encoder终态，staged临时文件清理，已存在 final不覆盖。
3. compaction expected rows/input bytes/output bytes与深度重开一致；Manifest连续 coverage、level、水位、range和reader lease不变。
4. 100k/1m `${PERSISTENT_DIR}` production oracle通过；相对 ADR-0039 Base-only基线，publish吞吐和Run point P95不得回退3%，checkpoint不得回退5%，峰值 RSS不得增加。若 Delta sink没有可测内存收益，仍可因统一有界所有权启用，但必须如实记录。
5. Linux x86-64与原生Linux ARM64的全部质量门禁、审计及两个方向backup消费继续成功。

## 非目标与影响

本 ADR 不改变 Run v1或Columnar v2格式，也不把 `ImmutableRun` 的长期 bytes/inner复制替换为file-backed source；后者仍需独立 random-access reader设计。checksum pass会增加顺序读字符和少量 CPU，换取最终 header覆盖后的真实强摘要与消除完整 output Vec。

## 实现与证据

提交 `0feda2a` 完成 `SortedRunEncoder<S>`、non-zero inner region、freeze/compaction/residual 的 staged file sink、memory/file逐字节恒等、失败终态和单 source outer/inner ownership。Run golden digest保持 `5a127c229f15bf0c2712faac861fa219855b18e1a016ae4f7c5d3015f6d97ba4`。Delta sink单独启用时两次1m峰值为832,928/845,136 KiB，未通过相对Base-only 819,504 KiB的内存门禁，因此没有用单项结果宣称完成；随后ADR-0041消除长期inner副本后才通过联合门禁。

2026-09-09 GitHub Actions run `34298582181` 中，`quality-x86-64`、`quality-arm64`、`audit` 及两个方向portable backup全部成功。ADR-0042随后把发布后的read-back Vec替换为同一文件句柄上的有界source；该后续优化不改变本ADR的Run v1字节与发布顺序。
