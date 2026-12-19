# ADR-0039：文件后端的有界 Columnar 输出

状态：Implemented（Base checkpoint）
日期：2026-09-09

## 背景

增量编码已经把 checkpoint 与 compaction 的逻辑行缓冲限制为一个 row group，但 `SortedSegmentEncoder` 仍把完整 segment 写入 `Vec<u8>`。Base 发布随后把该 Vec 写到临时文件、整文件读回、逐字节比较，再复制给 `SegmentReader`。因此一个输出 segment 在发布窗口可能同时出现 constructed、read-back 和 reader 三份完整字节；segment target 或 hard limit 增大时，峰值 RSS 仍按输出大小增长。

这不是 SIMD 能解决的所有权问题。对单个顺序输出启用异步 I/O 也不会减少副本，而且会增加队列、pinning、取消和跨架构实现分支。应先建立有界、可复用的输出抽象，再用真实持久介质测量决定是否需要平台专用 backend。

## 决策

### 1. 模块边界

`storage-columnar` 提供泛型、同步、可寻址的 segment encoder，sink 契约为标准 `Read + Write + Seek`：

- 默认 memory sink 保留现有 `SortedSegmentEncoder::new`/`finish` API 和 canonical bytes，供小制品、测试及不拥有文件系统的调用方使用；
- file sink 通过独立构造器注入，格式层不创建路径、不执行 rename/hard-link、不知道 Manifest；
- encoder 只拥有 sink、一个 row group、固定大小的 group directory entry 和累计统计，不拥有全量逻辑行；
- sink 必须初始为空且位于 offset 0，违反契约 fail closed。

`storage-local::publisher` 提供 RAII `StagedImmutable`：在目标目录以 `create_new` 创建不可预测临时名，实现上述标准 I/O traits，并独占 temporary/final path。commit 顺序固定为 `flush → file sync_all → no-replace hard-link → 删除临时目录项 → directory sync_all`。未 commit、编码失败、panic unwind 或后续校验失败时 Drop 只清理自己的临时路径，绝不删除最终路径或其他文件。

### 2. 格式完成与摘要

文件格式和 golden digest 不变：先保留 64-byte header，逐 group 追加 block，流式写 directory，再回填 header。因为 header 在末尾才确定，不能把写入时的增量 hash误当成最终摘要。完成流程必须：

1. 回填 header 后从 offset 0 以固定有界 scratch buffer 顺序读取 header、blocks 和 directory；
2. 同一遍计算 segment footer 所需的 BLAKE3，以及 Manifest 整文件 BLAKE3/CRC 的前缀状态；
3. 生成 footer，把 footer 同时追加到文件和 Manifest 摘要状态；
4. 校验最终长度不超过 `max_segment_bytes`，返回 row/group/buffer/encoded byte统计及完整文件 integrity；
5. 任一步 I/O、checked arithmetic、短读/短写或 seek 失败都把 encoder 置为不可复用失败状态。

每个 group 暂时仍用有界 Vec 生成列块；其上界受 `row_group_rows`、单 row/payload 与 segment 限制。directory 为每 group 32 bytes并受 `max_row_groups` 限制。由此构建期 heap 目标为 `O(row_group payload + group count)`，不再是 `O(encoded segment bytes)`。

### 3. Base 发布与重开

multi-Base checkpoint 从 segment 第一行开始直接写入本目标目录的 staged file。关闭 segment 后先 commit，再恰好读取一份最终 bytes 交给当前内存型 `SegmentReader`；读取结果必须通过格式内部 footer/CRC/canonical 校验，并与 encoder 返回的整文件 BLAKE3/CRC/length 相同。Manifest binding直接采用这组已对拍 integrity，不再保留 constructed Vec，也不为 reader 做第二次 clone。

旧 Manifest 在新 Manifest durable publish 前始终是 authority。任何中途失败都不切换内存状态；已经 commit 的新 segment 是可识别 orphan，由既有启动协调与 quarantine 规则处理。空间 admission 同时保留 configured worst-case preflight 和实际 encoded bytes复核。

### 4. 扩展顺序

本 ADR 的接口必须允许后续两个独立切片，不把它们伪装成本次完成：

- Delta Run sink：外层 envelope 预留 header，在 inner segment 完成后回填 coverage/row/length并生成外层 footer，使 freeze/compaction 同样不持有完整 output Vec；
- file-backed random-access reader：将 bytes ownership替换为经校验的 bounded source，metadata 打开分块校验，point read只读取候选 block，全扫描顺序预取；保持 memory source 作为测试与小制品 backend。

二者共享格式层 sink/source SPI，不在查询、Manifest 或 Engine 中增加平台分支。

### 5. SIMD、异步 I/O 与跨架构

首版只用可移植同步 I/O。BLAKE3/CRC 依赖已有库自己的安全 runtime dispatch；数据库不持久化 CPU feature，不使用 native endian/`usize`，x86-64 与 ARM64 必须生成完全相同 bytes。`io_uring` 仅在文件后端、direct/buffered 模式、queue depth、取消/磁盘满语义和同步 fallback 都有故障测试，并在指定 HDD/NVMe 上相对本实现达到 ADR-0031 收益门槛后才可进入默认路径。

## 验收门禁

1. memory sink 与 file sink 对空 segment、单 group、多 group、边界 payload 生成逐字节相同制品，现有 golden digest 不变。
2. 注入 seek/read/write/flush/sync/publish 失败时不得出现活动 Manifest切换、最终半文件或遗留临时文件；目标同名必须返回稳定冲突错误。
3. Base checkpoint 的 `maximum_buffered_rows/bytes`、encoded bytes、binding digest/CRC/rows/range 与深度重开结果一致；restart、backup/restore、pinned lease与多段回收测试全绿。
4. Linux x86-64 与原生 Linux ARM64 的 fmt、strict Clippy、全部测试、production build、HTTP E2E 和双向 backup interchange继续阻断。
5. 在 `${PERSISTENT_DIR}` 持久路径用相同 1m production workload 对拍 oracle。checkpoint P95不得回退超过 5%，point P95不得回退超过 3%，物理放大不得增加；峰值 RSS 至少下降 5%才默认启用，否则保留实现但不切换生产默认。

## 非目标与影响

本切片不改变 Columnar v2 bytes、不宣称冷缓存 HDD SLA、不引入 direct I/O，也不解决 reader 长期持有完整 encoded bytes。它消除发布窗口的多份大对象并建立后续 file-backed run/reader 的复用边界。额外一次有界顺序 hash/read是 header 回填后获得最终强摘要所必需；是否用并行 checksum或异步队列必须另有测量和 ADR。

## 实现与验证证据

提交 `d7d71bf` 实现泛型 region-0 sink、RAII staged publisher、integrity对拍及 Base checkpoint默认切换。memory/file sink canonical identity、abandon/race cleanup、接近空间上限时 bytes单计与 hard-link entry双预留均有直接测试；本地 strict Clippy、全部测试、locked production build、架构检查和完整 HTTP E2E通过。

同一 `${PERSISTENT_DIR}` production 1m workload复跑两次。第二次为 publish 45.50k rows/s、Run/Base point P95 95/94 µs、checkpoint 2.211 s、峰值 RSS 819,504 KiB、物理放大 1.000×；相对前一实现 869,072 KiB峰值下降约 5.70%，通过本 ADR 默认启用门槛。首轮峰值 821,296 KiB、checkpoint 2.672 s，Run point P95曾出现与变更路径无关的115 µs噪声，复跑前未忽略该失败样本。两轮 oracle digest均为 `f8f3d1ac6bf8e674731002d40f21e447d78c37ccd0606d0d3df7ca52424af621`。

2026-09-09 GitHub Actions run `34296290582` 中，`quality-x86-64`、`quality-arm64`、`audit`、`portable-x86-64-to-arm64` 与 `portable-arm64-to-x86-64` 全部成功。Delta Run sink与file-backed reader仍分别由 ADR-0040及后续设计处理，因此本状态只表示 Base checkpoint实现完成。
