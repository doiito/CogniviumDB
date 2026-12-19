# ADR-0200：图分析 v2 六文件控制面与原子 Finalize

- 状态：Accepted（实现进行中）
- 日期：2026-09-16
- 关联：ADR-0191、0192、0197～0199

## 决策目标

图分析 v2 的四个分页数据文件已经有页 CRC、内容强摘要、root 强摘要和完整 readback，但生产发布还需要一个无循环、
可重放、可审计的六文件控制面。finalizer 必须在 HDD workspace 中流式工作，不得把四个大文件重新读入内存，也不得在
metadata 或 checksum 阶段绕过 frozen external plan。

最终文件集合固定且精确为：

1. `vertices.bin`
2. `topology.bin`
3. `scores.bin`
4. `memberships.bin`
5. `analytics.meta.json`
6. `checksums.bin`

未知、缺失或重复文件一律拒绝。控制文件使用 canonical JSON：固定结构、拒绝未知字段、map 使用 key 顺序、没有可选的
非确定空白。它们的大小分别受 16 MiB 硬上限约束。

## 无环发布顺序

finalizer 严格按以下顺序执行：

1. 写四个分页文件；每次写入后从 store-owned staging namespace 重新打开。
2. 校验 workspace 返回的字节数和 BLAKE3，再使用 v2 reader 完整扫描每页，核对 header/footer、页 CRC、codec 上界、
   page chain、root digest、content digest 和语义 root。
3. 由回读得到的事实生成 `analytics.meta.json`；metadata 记录 descriptor/config/source 绑定、图计数、拓扑证明、四文件
   control、作业身份和执行收据。写入后重新打开并按 schema 与期望值逐字段校验。
4. 由 workspace 返回的前五个 `ArtifactFile` 生成 `checksums.bin`。它记录前五个文件的精确字节数/BLAKE3、四个分页
   文件的 root/content digest 和拓扑证明，并对 canonical body 再做一个 domain-separated BLAKE3 seal。
5. 重新打开并验证 checksum 文件；核对它和 metadata、四个分页文件、workspace receipt 完全一致。
6. 只有六文件均完成且所有 scratch 已删除，builder 才返回成功。真正的 generation 发布仍由 artifact store 在外层 manifest
   事务中一次完成。

`checksums.bin` 不把自身放入内部 inventory，否则会形成不可解的自摘要循环；其字节数和 BLAKE3 由外层 artifact manifest
覆盖。metadata 也不记录自身摘要。这样依赖图严格为“四大文件 → metadata → checksums → 外层 manifest”。

## Metadata v2 合同

metadata schema 版本为 1，至少包含：

- format major/minor、provider、descriptor digest、config digest；
- source generation/snapshot、profile projection digest（未 profile 时显式为空）；
- vertex/edge 数、结果行数和 topology proof digest；
- 四个分页文件各自的 kind、字节数、记录数、页数、root bytes、root digest、content digest 和 workspace file digest；
- 按 canonical job ID 排序的作业收据：算法、job config digest、目标文件、行数、迭代/收敛/近似标志、图读取、scratch、
  level/run/merge 指标。

打开时 normalized config 仍是权威配置；metadata 的 job identity 必须和配置重新计算结果相同。不能依赖 metadata 注入新 job。

## Checksum v2 合同

checksum body schema 版本为 1，固定 domain 为 `cognivium.graph-analytics.v2-checksums.v1`，包含：

- source snapshot、config digest、topology proof digest；
- 前五文件的 `bytes + BLAKE3` inventory；
- 四个分页文件的 `root digest + content digest`。

seal 计算输入为 domain 的 length-prefix bytes 和 body 的 canonical JSON。decoder 重新编码 body 后验证 seal，拒绝 unknown field、
大写/非 BLAKE3 digest、文件集合漂移、root 集合漂移、零摘要和大小不一致。外层 manifest 再与 inventory 交叉验证。

## HDD、CRC、压缩与架构门禁

控制面只增加至多两次小文件顺序写和回读；四个大文件的验证继续通过 256 KiB～4 MiB extent 合并，不执行随机全文件
散读。页 CRC 使用统一 CRC-32/ISO-HDLC runtime：x86_64 可运行时选择 PCLMUL，ARM64 可选择 CRC 指令，均保留 portable
oracle；控制文件使用 BLAKE3 强摘要，不重复实现 CRC。Raw/LZ4/Zstd 仍通过统一 page-codec registry，先验证编码上界再分配或
解压。

`io_uring`、Direct I/O 和 SIMD codec 只能由共通 backend/runtime capability 替换，不进入持久格式或 finalizer 业务逻辑。
只有物理 HDD 的 cold/warm P50/P95/P99、CPU、RSS、写放大和双架构一致性门禁证明收益后才默认启用。

## 验证门禁

- golden round trip、字段/文件/root 集合严格性和 deterministic bytes；
- metadata/checksum 任意 digest、长度、snapshot、proof、seal 损坏均 fail closed；
- emitter 两遍来源漂移、final reopen 漂移、部分写、scratch 遗留和第 1～6 文件故障注入；
- `${PERSISTENT_DIR}` 上真实文件后端的六文件 build/restart/range query/scrub/E2E；
- x86_64 与 ARM64 原生 runner 相互生产/消费相同 golden，portable/auto CRC 均执行。
