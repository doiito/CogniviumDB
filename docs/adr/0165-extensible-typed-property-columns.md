# ADR-0165：可扩展的类型化属性列与 MVCC 安全谓词下推

- 状态：Accepted；portable codec、3.2 typed pack v2、内建投影、独立统计制品、可扩展谓词、受治理物理扫描与 Manifest v6 runtime binding 已实现；跨 source MVCC 合并、物理 HDD/双原生认证待完成
- 日期：2026-09-14
- 前置：ADR-0028、0044、0045、0075、0114、0158、0160

## 问题

当前 Columnar Base v3 已把身份、类型、提交序列、操作、payload offset 和分页 payload 分列，具备选择性点查、延迟物化、页级 codec/CRC、合并 extent、范围 lower-bound 和完整资源账本；但 Resource 与 Claim 的业务字段仍只存在于 canonical JSON payload。按 tenant、状态、predicate、valid interval 或常用属性顺扫时必须物化并解析每个候选 payload，既放大 HDD 传输和解压，也阻止固定宽度字段的向量化比较。

类型化列不能成为第二份业务真相。Resource/Claim 的 canonical object、系统时间 closure 和统一 commit sequence 仍由权威记录决定；列只是在固定 projection generation 下可重建的读取投影。任意列缺失、滞后、损坏或运行时不支持时，必须回退权威 payload 或明确失败，不能漏掉本应可见的行。

现有 v3 可跳过未知 optional column，但 descriptor 没有字段身份、数据类型、projector generation 和列级统计信息。把每个业务字段直接占用全局 column ID 会造成格式、领域模型和查询算法耦合，也无法让后续 Schema 投影、更多值 codec 或索引算法复用。

## 决策

### 三个相互独立的扩展面

新增对象安全的类型化列运行时，分为三个注册表：

1. `TypedProjectorRegistry`：以 `(projector_id, version)` 注册领域 projector。projector 根据 `type_url/schema_version/payload` 产生有序字段值；底层存储不依赖 Resource、Claim 或 JSON-LD 模型。
2. `TypedValueCodecRegistry`：以 `(codec_id, version)` 注册列值 codec。首个内建集合覆盖 presence bitmap、boolean bitpack、signed integer order transform、IEEE-754 total-order bits、UTF-8/reference dictionary 与 offset bytes；格式不依赖宿主端序。
3. `TypedPredicateRegistry`：以 `(algorithm_id, version)` 注册 exact/range/prefix/interval 等谓词算法。算法只解释匹配类型的列和统计，不拥有 ACL、MVCC、Claim 状态或 canonical 语义真相。

注册项必须 `Debug + Send + Sync`，ID/version 非零且不可重复。每个实例提供稳定 name、capability 和配置摘要；打开已有文件时缺失 required 能力返回 `INCOMPATIBLE_FORMAT`，未知 optional projection 整体跳过并走权威路径。正式格式和公共文档不绑定任何外部实现名称。

### 投影 Schema 与稳定字段身份

`TypedProjectionSchema` 包含非零 schema ID/version、projector identity、适用的 `type_url + source schema range`、projection generation、字段上限及稳定 digest。每个字段包含：

- 非零 `field_id` 和规范 UTF-8 名称；同一 schema 中严格递增且唯一；
- `value_kind`：boolean、signed integer、finite float、timestamp、UTF-8 string、resource reference；首版不把任意 JSON、向量或大文本伪装成普通列；
- cardinality、nullable、codec identity、最大值字节数和可选 predicate capability；
- 是否产生 min/max、null count、dictionary bounds 等保守统计。

Resource 内建投影至少覆盖 tenant、对象 kind、version、system-from、deleted，以及 Resource/Entity/Artifact/Chunk 各自的常用短字段和 retention 时间/hold；Claim 至少覆盖 tenant、subject、predicate、typed-object tag/标量值、status、valid/system interval、confidence 和 observation ID。动态 attributes 只由显式 schema 选择后进入列，未注册或超大值继续留在冷 payload。投影输出必须确定性排序；同一 source bytes/schema/runtime 在 x86-64 与 ARM64 产生逐字节相同结果。

### 物理格式

不静默改变 v3 reader 语义。首个实现写 Columnar format 3.2，在每个 row group 的 authority columns 之后加入一个 optional typed-directory column，再加入零到多个 typed-value columns。旧 3.0/3.1 和 v2 继续只读；不启用 projection 时仍写 3.1 的逐字节格式，避免无功能变化的全库重写。

typed-directory 固定包含 magic、format、row count、projection schema identity/digest、字段条目、目录 CRC 和强摘要。字段条目绑定 `field_id/value_kind/codec_id/version/flags/value offset/length/logical bytes/presence/null/min/max/encoded CRC/decoded CRC`。value column 与 row group 的物理 ordinal 一一对齐，Delete 和不适用 type 的位置必须 absent。任何列不得重排、删减或合并 authority rows。

数值使用显式 little-endian 或可排序大端编码；float 拒绝 NaN/Infinity 并使用跨架构稳定 total-order transform。字符串字典按 UTF-8 bytes 排序，ordinal 使用有界 bitpack；低基数 boolean/status 使用 bitmap/RLE 候选 codec。列数据可复用共通 PageCodecRuntime 进行 Raw/LZ4/Zstandard 分页编码，编码前后分别保存 CRC，目录和整个不可变文件继续有强摘要。

目录在 row-group metadata prefix 中可独立定位；点查未请求 typed 字段时不读取 value page。扫描把同一字段的相邻页合并成不超过 `max_read_extent_bytes` 的 positioned extent，不跨未请求 gap。一个未知 optional typed pack 可跳过；已声明且被查询使用的列 CRC/摘要错误必须 fail closed，不能静默回退被篡改的同 generation 数据。

Base 与 Delta Run 使用相同列合同。Manifest v6 文件 binding 增加 optional canonical registry digest 与 contract version，文件自身强摘要已经绑定完整列制品字节，不重复保存含义相同的制品摘要；一次 checkpoint/compaction 先写完 authority 与列、全量回读验证，再以同一 Manifest 原子发布。不存在绑定的旧文件合法但不具备列能力。projection schema 切换产生新 generation；新旧文件可共存，planner 只对完整 registry digest 匹配的 source 下推。

### MVCC 安全查询

新增 provider-neutral `TypedPropertyPredicate` 与有界分页接口；predicate 明确字段 identity、值类型、operator、上下界、snapshot、rows/bytes/deadline 和请求 observer。执行遵守：

1. row-group min/max/null/dictionary 统计只能产生保守 `may_match`；无法解释、类型不匹配或统计缺失必须保留 group。
2. 每个 Base、Run 和 memtable 只产生 `(ResourceId, commit_seq, match-state)` 候选，不直接宣称最终结果；同 source 内不得跨过 Delete、类型变化或 snapshot 之后版本。
3. 所有 source 按现有 `(ResourceId, commit_seq)` lazy k-way merge 选择 snapshot winner。只有 winner 为 Put、目标 type/schema 且它自己的 typed 值满足 predicate 才可返回。
4. winner 来自无列旧 source、当前 memtable 或不匹配 generation 时，仅物化该 winner 的 canonical payload，并由同一 projector 复核；解析失败属于 authority corruption，不是“不匹配”。
5. 返回行仍逐项核对物理 identity/type/schema/commit；ACL、tenant、system/valid time、Claim 状态和 Evidence gate 继续由上层权威 repository 执行。类型列可以提前拒绝，但不能替代这些门禁。

当 source 能证明 `unique Put + homogeneous type + max_commit <= snapshot + 无更新覆盖` 时，可采用 full-decode-free 快路；否则必须走 winner-first merge。对结果 payload 的最终读取按 row/page 聚合，避免每个 ID 一次随机 I/O。

### 预算、失败与可观测性

配置新增独立硬上限：schemas、fields/schema、projected bytes/row、typed bytes/group、directory bytes、value pages/group、predicate candidates、materialized fallback rows/bytes、decode session bytes。所有乘加先 checked；projector 逐行写入受限 sink，不得返回未计费的全量临时 map。encoder 的 buffer/scratch 估算包含 typed builders、dictionary、bitpack 和压缩最坏峰值；reader 的目录、页、解码和候选分别由父内存账户准入。

请求收据增加 typed metadata/value 的 read calls/bytes、groups considered/pruned、rows tested/matched、fallback materializations、每 codec encode/decode 与 CRC calls/bytes/failures。进程指标报告 schema digest、文件/row-group/列数和压缩逻辑/物理字节；禁止把逻辑列命中数当成物理 I/O。

projector 超限、codec 不满足合同、CRC 错误、deadline、内存/设备队列拒绝和短读均返回稳定错误并释放全部 reservation/lease。写端任一点失败不发布 Manifest；启动 orphan 协调只处理已有 marker 证明属于本数据库的 staging 文件。

## 模块拆分

- `storage-columnar/src/typed/contract.rs`：公开 schema、字段、值、predicate 与稳定错误合同。
- `storage-columnar/src/typed/registry.rs`：projector/value-codec/predicate 三注册表及 digest。
- `storage-columnar/src/typed/format.rs`：3.2 typed directory/value columns 编解码和全量验证。
- `storage-columnar/src/typed/encoding/`：bitmap、integer、float、dictionary/offset codec；每文件保持在 3,000 行以内。
- `storage-columnar/src/typed/read.rs`：列裁剪、统计、页合并和 request-local 收据。
- `storage-delta/src/typed_merge.rs`：winner-first 多 source 合并和 memtable fallback。
- `storage-local/src/typed_scan.rs`：Manifest-bound snapshot API、预算、observer 与分页。
- `src/engine/authority/typed/`：Resource/Claim projector 和最终领域门禁；领域模型不得下沉到 storage crates。

`format_v3.rs` 只保留格式组合和向后兼容入口，typed 实现不能继续堆入该文件；新模块均接受既有共通 CRC、PageCodecRuntime、ByteSource、cache、deadline 和设备 governor 能力。

## 验证与硬门禁

1. 格式 golden：empty/null/边界整数/负数/float `-0`、UTF-8、超长/非法值、Delete、多 type、多 schema；x86-64/ARM64 bytes、CRC、digest 和 predicate trace 完全一致。
2. 模型/property/fuzz：随机多版本、tombstone、类型切换、重叠 Base/Run/memtable 与任意 snapshot；下推结果必须逐项等于“先选 canonical winner，再解析过滤”的 oracle，禁止 false negative。
3. 兼容：v2、3.0、3.1 无列回退；3.2 未注册 optional schema 回退；缺失 required codec、摘要/CRC/offset/统计篡改 fail closed；新文件不被旧 writer 误写。
4. 故障矩阵：typed header/directory/value/page/footer/Manifest 发布的每个 write/flush/file-sync/rename/directory-sync 边界；恢复只见旧代或完整新代。
5. 资源矩阵：1～最大字段、极端稀疏/低基数/高基数、压缩炸弹、超预算、deadline、并发 scan/checkpoint/backup/reclaim；内存、lease、设备 permit 和 cache 最终归零。
6. E2E：Resource exact/range/prefix 与 Claim predicate/status/valid-time 查询跨 checkpoint、Run、重启、备份恢复和 schema generation A/B，结果及权威门禁一致。
7. 性能：production profile，在仓库所在持久硬盘先做软件消融；最终在独占物理 HDD 以 cold/warm cache、QD 1/2/4、1/64/256 字段、1%/10%/100% selectivity 和前台查询+checkpoint 干扰各至少 30 对交替样本，记录 P50/P95/P99、payload bytes avoided、typed bytes read、CPU/CRC/codec、leaf block I/O、deadline miss 与维护债务。
8. SIMD 只用于无 unsafe 或经独立审计的共通 bitmap/比较/CRC/codec 内核，运行时检测后派发，portable scalar 是格式 authority；x86-64 与 ARM64 必须各自原生通过正确性、sanitizer/静态检查和性能门禁。cross compile/QEMU 只诊断，不能关闭原生门禁。
9. `io_uring`、Direct I/O、read-ahead 和更激进压缩必须各自独立 A/B，并保持同一 selection trace、冷热状态和 device receipts；没有显著且置信区间稳定的 HDD 尾延迟/吞吐收益时不进入默认路径。

## 实施顺序

1. 独立提交本 ADR，冻结扩展点、3.2 格式、MVCC 安全规则、预算与硬门禁。
2. 先实现 contract/registry/portable codec/golden，再接入 3.2 writer/reader；保持无配置时 3.1 bytes 不变。
3. 接入 delta winner merge、LocalStorage typed page API、Resource/Claim projector 和最终复核；完成 checkpoint/reopen/backup E2E。
4. 完成错误/断电/资源矩阵和全 workspace 门禁，再在持久工作盘保存可复现实验报告。
5. 物理 HDD 与原生 ARM64 环境缺失时如实保持门禁开放，不以 tmpfs、虚拟盘、交叉编译或单样本替代生产认证。

## 当前实现边界（2026-09-14）

已落地的 foundation 包括：稳定 projector/schema/field identity 与 registry digest；boolean、signed/unsigned integer、finite float、timestamp、UTF-8/reference 的跨架构 portable 编码；presence、bitpack、排序字典、min/max、encoded/decoded CRC 和强摘要；Resource/Claim 内建 schema；可扩展 typed predicate registry 及 scalar exact/null/range/prefix 内核；Columnar 3.2 optional typed pack 与独立 statistics pack 写入、完整打开跨制品校验及旧 reader 权威回退；逐 row-group 的 typed writer scratch 预准入、累计值上限和编码字节观测；pack v2 独立 header/directory CRC、单字段 extent 校验和选择性物理读取；统计 `may_match` 剪枝、有界候选物理扫描、schema/generation/digest 绑定、pack v1 整包兼容、旧格式显式 fallback、分层 source receipt 与 retained decode/candidate memory reservation；Manifest v6 对新 Base/Run 绑定完整 registry digest，并在运行时不匹配、缺失证明和旧文件上使用 authority-only reader。

这一状态仍不是完整 typed property query。当前读原语已通过独立可校验目录只读取所选 value extent，并用 non-resident source 证明实际 backend bytes 不包含其他 value/footer；目标 extent 损坏 fail closed，未请求 extent 损坏由目标窄读隔离而被完整 `verify()` 捕获。独立 statistics pack 可在读取 value extent 前给出安全否定证明；64 组、62 组剪枝的持久 ext4 warm A/B 中 source bytes 减少 69.51%、calls 减少 63.54%，但该虚拟盘结果不替代物理 HDD。尚未实现 Base/Run/memtable winner-first 合并、LocalStorage 分页接口、Engine authority fallback 复核、字段页压缩或完整物理 HDD/双架构性能矩阵。因此需求追踪仍保持 Partial，README 中“完整 typed property 列仍在路线图”保持不变。
