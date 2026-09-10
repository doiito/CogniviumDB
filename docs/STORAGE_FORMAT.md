# WAL、Manifest 与 Checkpoint 格式设计

状态：WAL v1 + Columnar Base v3（v2只读兼容）+ Delta Run v1 + Base Manifest v4/v5 implemented；生产验收状态见需求矩阵。

## 不变量

1. strict 成功只在完整 frame 和 commit marker 完成 sync 后返回。
2. sealed WAL segment 不可修改，Manifest 中保存 size、首末提交序列、内容强 hash 和前段 hash。
3. 当前 segment 只容忍末尾不完整 frame；sealed segment 的任何不完整或校验错误均使恢复失败。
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

现有 version 1 frame 保持可读：

~~~text
magic[4] | version:u16 | flags:u16 | payload_len:u64 | crc32:u32
payload
commit_marker[8]
~~~

payload 是 versioned durable record。新语义只增加 payload record variant，不更改 frame envelope。magic 固定 `CGWL`、version=1、flags=0、整数 little-endian、CRC 为 IEEE、marker 固定 `COMMIT!!`。ADR-0054 在下一笔追加前 seal 上一满段，上一笔成功不再依赖随后轮转；单个超大合法 frame 允许 segment 超过目标尺寸，但 payload 上限保持 64 MiB。默认 vectored write 处理短写/Interrupted，不拼接额外 payload。写入或同步结果不确定则隔离整个 writer，禁止在坏尾部继续写。

WAL Manifest v1 的 sealed ID 严格递增，允许因残留空段跳号；提交覆盖必须从 1 连续且与实际 frame 数完全一致。`durable_head` 只等于最后 sealed 的提交，current first 是其后继；活动 current 中完整帧决定恢复 head。孤儿段不能覆盖/截断，下次分配跳过占用编号。主 crate MSRV 为 1.94.1，文件格式不依赖 CPU 位宽或可选指令。

## 恢复

1. 获取内核独占文件锁；LOCK 是稳定 inode，退出不删除。已有 FORMAT/CURRENT 必须为内容精确匹配的 regular files。
2. 已有 FORMAT 要求 WAL 目录、Manifest、全部引用段存在，不创建丢失状态。没有 FORMAT 时只能继续可证明为空的初始化，先同步 WAL，再发布 CURRENT，最后发布 FORMAT。
3. 有界读取 Manifest，按顺序单遍校验 sealed size、CRC、BLAKE3 chain 和实际 frame 数；校验 current 的完整前缀，完整损坏一律拒绝。
4. 在任何修复前同步已观察到的 current、Manifest、WAL 目录与父目录；同步失败不执行尾部截断。仅 current 物理不完整尾部可截断，并同步截断后 seek 到完整前缀结尾。
5. 打开 checkpoint 并验证全部引用文件；从 checkpoint 重建状态，与 WAL 重叠 payload 逐条对拍，再重放尾部。每个 payload 序号都必须等于物理 frame ordinal。
6. 验证最终 commit sequence、完整覆盖与两个存储层一致。
7. Base 的未引用受管文件遵循隔离回收协议；WAL 孤儿/暂存文件保留、不自动删除或激活，并受目录容量约束。只读 WAL `inspect/verify` 不执行上述同步、截断、创建或回收；管理 CLI 先调用 Database::open，仍具有正常恢复副作用。

## Checkpoint 发布

checkpoint writer 从固定 snapshot 生成带 CRC 的临时 segment，完成内容 hash、文件 sync 后 rename。随后生成新 base Manifest 并原子替换。恢复必须能够使用旧 Manifest 或新 Manifest，不能观察到两者之间的组合。CURRENT 持续指向 WAL，不由 checkpoint 修改。

## Columnar Base v3

Base v3 以 `(resource_id, commit_seq)` 严格升序保存通用 MVCC physical row，默认每2,048行形成row group。每个group含固定header、按稳定`ColumnId`升序的descriptor、列数据与footer。authority列为resource/type dictionary+ordinal、per-ID commit delta-varint、schema RLE、Put/Delete bitmap、payload offsets和paged payload；descriptor绑定codec ID、flags、physical/logical范围与CRC。未知optional列经结构和CRC验证后跳过，未知required列或codec fail-closed。文件全部使用显式little-endian；header、descriptor、block、page directory、page、footer与Manifest形成分层CRC/BLAKE3绑定。

payload page默认32 KiB，page directory记录logical/physical range、raw或adaptive Zstandard level 1 codec/version、encoded CRC和decoded CRC。显式adaptive压缩先做固定无分配采样，只有预计可压缩才尝试level 1，且至少节省12.5%才写压缩页；高熵或收益不足逐页写raw。decoder在分配/解压前检查page绝对上限、encoded/decoded长度、expansion ratio与codec版本，先验encoded CRC、后验decoded CRC。默认配置保持raw，adaptive模式需要按工作负载显式启用。

reader 在任何业务行可见前验证 count/descriptor/range/ordinal/RLE/bitmap padding、payload boundary、block/global MVCC 顺序、commit range、CRC 和强摘要。decoded row-group cache 由数据库级 content-key pool 同时限制 group 数和 estimated bytes；只有全部已注册唯一内容的完整 footprint 可驻留时，普通 point/scan 才填充 cache，更大的活动集合使用MVCC安全的metadata scan与延迟payload物化。authority metadata列一次连续读取；相邻payload page合并为默认不超过1 MiB的extent并由同group deferred rows复用。point先在有序group `max_id`目录做lower-bound，再对覆盖目标ID的连续group执行无分配dictionary/ordinal二分，只物化目标snapshot行。snapshot固定`Arc` multi-Base view和当时有界delta，checkpoint切换不会复制或改变旧view。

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
