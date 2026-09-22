# WAL、Manifest 与 Checkpoint 格式设计

状态：WAL v2（v1 可读、首次写入原子切换）+ Columnar Base v3（v2只读兼容）+ Delta Run v1 + Base Manifest v4/v5 implemented；生产验收状态见需求矩阵。

## 不变量

1. strict 成功只在完整 frame 和 commit marker 完成 sync 后返回。
2. sealed WAL segment 不可修改，Manifest 中保存 size、首末提交序列、内容强 hash 和前段 hash。
3. 当前 v2 segment 只容忍有效头约束下的不完整尾部；v1 完整头后的不完整 payload/marker 因歧义拒绝。sealed 的任何不完整或校验错误均使恢复失败。
4. Manifest 通过临时文件、文件 sync、原子 rename 和目录 sync 发布。
5. Manifest 只能引用已经创建并同步的文件；目录扫描不能猜测 active generation。
6. checkpoint 固定 commit sequence，先发布不可变数据文件，再原子更新 Manifest。
7. WAL 只有在 checkpoint 已验证且备份/副本保留策略允许时才能归档或回收。

## 目录

~~~text
database/
├── CURRENT
├── FORMAT
├── wal/
│   ├── MANIFEST.json
│   ├── WAL-000001.log
│   ├── WAL-000002.log
├── base/
│   ├── MANIFEST.json
│   ├── BASE-00000000000000000001-0000.cvseg
│   ├── BASE-00000000000000000001-0001.cvseg
│   └── RUN-00000000000000000002-0000.cvdelta
└── LOCK
~~~

CURRENT 只包含 `wal/MANIFEST.json` 和换行，用于显式标识 durable truth 入口。WAL Manifest 包含 format、generation、当前 WAL ID、durable head 和 sealed segment 元数据。Base Manifest v4 独立包含 generation、base/durable-delta watermark、按互斥 ResourceID 范围排序的 Base binding 数组和按 coverage 排序的 run binding；每个 binding 保存文件角色、格式、row/commit/resource range、长度、BLAKE3 与 CRC。WAL 是提交真相，因此两个 Manifest 无需跨文件原子提交；base/run 是经 WAL overlap 对拍的物化恢复层。

## WAL frame

ADR-0055 的默认 writer 使用固定 32 字节 v2 头，所有整数 little-endian：

| 偏移 | 字段 | 字节 |
|---:|---|---:|
| 0 | magic `CGWL` | 4 |
| 4 | frame version=2 | 2 |
| 6 | flags=0 | 2 |
| 8 | payload length，最大 64 MiB | 8 |
| 16 | payload CRC-32/IEEE | 4 |
| 20 | 正数 commit sequence，必须等于 Manifest coverage 推导的帧 ordinal | 8 |
| 28 | 前 28 字节的 CRC-32/IEEE | 4 |

头后为 payload 与固定 `COMMIT!!` 8 字节 marker。必须先验证完整 header CRC，再信任 length 并判断 payload/marker 是否完整；不允许因长度位损坏自动丢弃已提交帧。相比 v1 每帧增加 12 字节，不增加同步次数。CRC 不是密码学认证。

既有 version 1 frame 保持可读，头长 20 字节：

~~~text
magic[4] | version:u16 | flags:u16 | payload_len:u64 | crc32:u32
payload
commit_marker[8]
~~~

业务 payload 的 record version 不变。两种帧均要求 magic/flags/marker 正确，CRC 使用同一 common auto/portable/hardware IEEE 内核。ADR-0054 在下一笔追加前 seal 上一满段，上一笔成功不依赖随后轮转；单个合法大 frame 允许 segment 超过目标尺寸。默认三片 vectored write 处理短写/Interrupted，不拼接额外 payload。写入或同步结果不确定则隔离整个 writer。

WAL Manifest v2 增加 `current_frame_version` 与 sealed descriptor 的 `frame_version`。缺失字段只默认成 1；Manifest v1 仅允许 v1 段，Manifest v2 允许继承 v1 sealed，但 current 必须为 v2。每段同版本，解析长度由 Manifest 声明决定，不根据未校验头猜测。sealed 最小帧长度分别为 28/40 字节。两版 sealed ID 均严格递增，允许孤儿跳号；提交覆盖从 1 连续，与实际帧数和 v2 header sequence 一致。`durable_head` 等于最后 sealed 的提交，current first 是其后继；current 完整帧决定恢复 head。

旧库合法 open/inspect 不升级。首次 append 先预检，再复用原子轮转发布 v2 Manifest 和新的空 v2 current，最后才写业务帧。非空旧 current 成为 v1 sealed；空旧 current 不产生 descriptor，但仍新建段并保留旧空文件。任意旧 sealed 和孤儿均不覆盖、不自动删除。v2 Manifest 在任何 v2 帧之前同步，旧 reader 先拒绝未知格式；降级必须停服务并恢复升级前验证备份，禁止原地降级 writer。根 FORMAT/CURRENT 不变。工作区统一最低 Rust 版本为 1.98.1，格式不依赖 CPU 位宽或可选指令。

## 恢复

1. 获取内核独占文件锁；LOCK 是稳定 inode，退出不删除。已有 FORMAT/CURRENT 必须为内容精确匹配的 regular files。
2. 已有 FORMAT 要求 WAL 目录、Manifest、全部引用段存在，不创建丢失状态。没有 FORMAT 时只能继续可证明为空的初始化，先同步 WAL，再发布 CURRENT，最后发布 FORMAT。
3. 有界读取 Manifest，按顺序单遍校验 sealed size、CRC、BLAKE3 chain 和实际 frame 数；校验 current 的完整前缀，完整损坏一律拒绝。
4. 少于 20 字节的 current 尾部按未完成头处理；v2 的 20～31 字节须先验证固定前缀，完整头先验证 CRC/sequence/length，再允许未完成 payload 尾部。v1 完整头但 payload/marker 不完整返回非重试 `WAL_LEGACY_TAIL_AMBIGUOUS`，保留所有字节，不能猜测修复。确认可截断后，先同步 current、Manifest、WAL 目录与父目录；任一失败不截断，再同步截断并 seek 到完整前缀末尾。
5. 打开 checkpoint 并验证全部引用文件；从 checkpoint 重建状态，与 WAL 重叠 payload 逐条对拍，再重放尾部。每个 payload 序号都必须等于物理 frame ordinal。
6. 验证最终 commit sequence、完整覆盖与两个存储层一致。
7. Base 的未引用受管文件遵循隔离回收协议；WAL 孤儿/暂存文件保留、不自动删除或激活，并受目录容量约束。只读 WAL `inspect/verify` 不执行上述同步、截断、创建或回收；管理 CLI 先调用 Database::open，仍具有正常恢复副作用。

## Checkpoint 发布

checkpoint writer 从固定 snapshot 生成带 CRC 的临时 segment，完成内容 hash、文件 sync 后 rename。随后生成新 base Manifest 并原子替换。恢复必须能够使用旧 Manifest 或新 Manifest，不能观察到两者之间的组合。CURRENT 持续指向 WAL，不由 checkpoint 修改。

## Columnar Base v3

Base v3 以 `(resource_id, commit_seq)` 严格升序保存通用 MVCC physical row，默认每2,048行形成row group。每个group含固定header、按稳定`ColumnId`升序的descriptor、列数据与footer。authority列为resource/type dictionary+ordinal、per-ID commit delta-varint、schema RLE、Put/Delete bitmap、payload offsets和paged payload；descriptor绑定codec ID、flags、physical/logical范围与CRC。未知optional列经结构和CRC验证后跳过，未知required列或codec fail-closed。文件全部使用显式little-endian；header、descriptor、block、page directory、page、footer与Manifest形成分层CRC/BLAKE3绑定。

payload page默认32 KiB，page directory记录logical/physical range、raw或adaptive Zstandard level 1 codec/version、encoded CRC和decoded CRC。显式adaptive压缩先做固定无分配采样，只有预计可压缩才尝试level 1，且至少节省12.5%才写压缩页；高熵或收益不足逐页写raw。decoder在分配/解压前检查page绝对上限、encoded/decoded长度、expansion ratio与codec版本，先验encoded CRC、后验decoded CRC。默认配置保持raw，adaptive模式需要按工作负载显式启用。

无 Manifest 绑定的 reader、v2 reader 和新文件发布重开在返回前验证 count/descriptor/range/ordinal/RLE/bitmap padding、payload boundary、block/global MVCC 顺序、commit range、完整 CRC 和强摘要。当前 Manifest 绑定的 v3 Base/Run 重开采用 `DeferredPayload`：读取并验证文件/group/列/page 目录、全部 authority metadata 和可选过滤分区，不读取 payload body，也不把 Manifest digest/CRC 表述为本次已重算；命中 payload 页仍先验 encoded CRC、解码后验证长度/膨胀比与 decoded CRC。`Database::verify`、备份复制/读回和显式 scrub 保持全文件读取。v2 因缺少独立 payload 页校验仍完整打开。

decoded row-group cache 由数据库级 content-key pool 同时限制 group 数和 estimated bytes；只有全部已注册唯一内容的完整 footprint 可驻留时，普通 point/scan 才填充 cache，更大的活动集合使用MVCC安全的metadata scan与延迟payload物化。authority metadata列一次连续读取；相邻payload page合并为默认不超过1 MiB的extent并由同group deferred rows复用。point先在有序group `max_id`目录做lower-bound，再对覆盖目标ID的连续group执行无分配dictionary/ordinal二分，只物化目标snapshot行。snapshot固定`Arc` multi-Base view和当时有界delta，checkpoint切换不会复制或改变旧view。

Storage API 的 `scan_type_batches` 使用 1..=65,536 行的显式 batch，并允许 visitor 提前停止；收集型 `scan_type` 是兼容 helper。Base、多个 run 和 captured memtable 通过每 source 一个 cursor 的稳定最小堆归并，选出每个 ResourceID 在 snapshot 的最新版本后才执行 tombstone/type 过滤，不再物化完整 visible-ID map。

## Delta Run v1 与 Manifest v4

memtable 达到 soft row/byte 阈值后按 MVCC key 有序冻结。run 外层保存独立 magic/version/feature、level、连续 coverage start/end、row count、inner length、header CRC、内部列式 segment、BLAKE3 和 footer CRC。空 run 可证明没有 mutation 的 commit 区间；任何非空行必须位于 coverage 内。

Manifest v4 的 run coverage 必须从 `base_watermark + 1` 无缝连接到 `durable_delta_watermark`。恢复以 durable delta watermark 作为 storage head，先与 WAL 重叠部分逐 commit 对拍，再重放尾部。达到 fan-in 的相邻同层 run 通过流式 k-way cursor 与 incremental sorted encoder 稳定归并到下一层；没有 oldest-safe-snapshot 水位时保留全部版本和 tombstone。checkpoint 可落在 run 内，此时原子发布新的有序 Base 数组和 `target + 1` 开始的 residual run。Base 仅在 ResourceID history 边界按 soft row/byte target 切分，单历史受 hard limit；point 通过 Manifest 范围二分最多触碰一个 Base。被新 Manifest 淘汰的每个文件等待 reader lease，随后移入 `base/quarantine/` 并按 grace、文件数和字节预算删除；重启只协调严格受管且未引用的完整文件，未知文件或 symlink fail-closed。

## 兼容

### Manifest v5 范围水位

首次局部 checkpoint 写 v5，在 v4 上新增 `range_watermarks` 数组，每项 `{start,end,watermark}` 表示完整键的半开范围；null 端点仅用于首尾无界。覆盖必须完整、连续、无重叠、相邻等水位必须合并。条目、水位、键长度与实际文件行头均校验；v4 不接受此扩展，v5 缺失此字段拒绝。范围水位始终在原 `base_watermark` 统一锚点与 `durable_delta_watermark` 完整前沿之间。

Base 只含 `seq <= W(id)` 的版本，Run 只含 `seq > W(id)` 的版本，二者物理唯一。Run coverage 仍从统一锚点之后连续到完整前沿；搬空的 Run 仍保留空时间覆盖文件。局部发布不提高统一锚点，不因此回收 WAL。Base 可跨水位分区，边界文件重写须保留范围外较新版本。全局 checkpoint 不能低于最大局部水位；成功后归一为全范围单水位但保持 v5。历史增补、备份和重开使用同一归属证明。详细不变量见 ADR-0052。

### 旧格式与迁移

新建checkpoint写Manifest v4与一个或多个Columnar Base v3；Delta Run v1内部同样使用v3 segment。reader仍能读取既有Columnar v2、v1 JSON checkpoint、扁平v2和单Base v3 Manifest，并只在下一次freeze/checkpoint自然迁移，绝不原地改写。reader遇到未知major、required feature/column/codec、文件角色、重叠/无序Base range或coverage缺口时fail-closed。格式变更需要golden fixture、旧版本只读和故障点矩阵。自更早单WAL预览格式的在线迁移和已checkpoint WAL回收尚未启用，两者在专用迁移/保留策略落地前保持fail-closed。

上述 v4 写入仅适用于未使用局部水位的路径；一旦发布 v5，不自动降级为 v4。仍复用的 v1 JSON Base 按原统一锚点核对旧 header，不能错误地拿局部最大水位验证它。
## 物理备份完成标记

`BACKUP-MANIFEST.json` v1 保留 format_version、commit_seq、created_at 和按规范相对路径排序的 files，每项包含 u64 bytes 与小写 BLAKE3。严格解析拒绝未知字段/版本、重复 key、非法 digest、路径穿越和文件/目录前缀冲突。默认硬上限为 16 MiB Manifest、65,536 文件、131,072 总目录项、1,024 字节相对路径/16 层；bytes 累加不得溢出。数据格式不依赖 CPU 架构。

只有数据文件同步及读回校验、固定 snapshot 的目标 WAL 完整验证、所有子目录/根与父目录同步完成后，才同步临时 Manifest、rename 并同步根/父目录。无最终标记不是完成备份，标记存在也必须校验全部依赖；rename 后同步错误不能被描述为确定未发布。只读 `verify-backup` 不执行 Database::open，检查范围为文件完整性而非业务恢复或密码学签名。详细协议见 ADR-0056。
