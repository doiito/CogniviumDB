# WAL、Manifest 与 Checkpoint 格式设计

状态：WAL v1 + Columnar Base v2 implemented；persistent delta run/compaction 继续按 ADR-0027 推进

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
│   └── BASE-00000000000000000001.cvseg
└── LOCK
~~~

CURRENT 只包含 `wal/MANIFEST.json` 和换行，用于显式标识 durable truth 入口。WAL Manifest 包含 format、generation、当前 WAL ID、durable head 和 sealed segment 元数据。Base Manifest v2 独立包含 checkpoint sequence、generation、row count、segment 长度、BLAKE3 与 CRC。WAL 是提交真相，因此两个 Manifest 无需跨文件原子提交；base 是经 WAL overlap 对拍的物化恢复层。

## WAL frame

现有 version 1 frame 保持可读：

~~~text
magic[4] | version:u16 | flags:u16 | payload_len:u64 | crc32:u32
payload
commit_marker[8]
~~~

payload 是 versioned durable record。新语义只增加 payload record variant，不更改 frame envelope。超过配置阈值后，在一次提交完成后 seal 当前段；单个超大合法 frame 允许 segment 超过目标尺寸，但 frame 上限保持 64 MiB。

## 恢复

1. 读取 CURRENT 和 FORMAT，并校验 WAL Manifest 格式。
2. 打开 checkpoint 并验证所有 base 文件。
3. 按 Manifest 顺序验证 sealed WAL 的 size、hash chain 和序列范围。
4. 从 checkpoint 重建权威内存状态，并与 WAL 中重叠 commit 的 payload 逐条比对；再从 checkpoint sequence 后重放 durable record。
5. 当前 WAL 尾部半帧截断到最后完整 commit；中部损坏停止。
6. 验证最终 commit sequence 连续且不小于 Manifest durable head。
7. 未被 Manifest 引用的文件移入 quarantine，绝不自动激活。

## Checkpoint 发布

checkpoint writer 从固定 snapshot 生成带 CRC 的临时 segment，完成内容 hash、文件 sync 后 rename。随后生成新 base Manifest 并原子替换。恢复必须能够使用旧 Manifest 或新 Manifest，不能观察到两者之间的组合。CURRENT 持续指向 WAL，不由 checkpoint 修改。

## Columnar Base v2

Base v2 以 `(resource_id, commit_seq)` 严格升序保存通用 MVCC physical row，并按最多 4,096 行分成 row group。每个 group 的列为 resource/type dictionary+ordinal、per-ID commit delta-varint、schema RLE、Put/Delete bitmap、payload offsets/data。文件固定 little-endian magic、major/minor、feature bitmap 和 row-group directory；header、每个 block 与 footer分别带 CRC，footer 还绑定前缀 BLAKE3，Base Manifest 再绑定完整文件摘要与长度。

reader 在任何业务行可见前验证 count/offset/ordinal/RLE/bitmap padding、payload boundary、block/global MVCC 顺序、commit range、CRC 和强摘要。row group 首次访问后进入 reader 共享惰性 cache；同 group 的 ResourceID/commit 使用二分点查。snapshot 固定 `Arc` base view 和当时有界 delta，checkpoint 切换不会复制或改变旧 base。

Storage API 的 `scan_type_batches` 使用 1..=65,536 行的显式 batch，并允许 visitor 提前停止；收集型 `scan_type` 是兼容 helper。当前 Phase 1 的 checkpoint 仍产生单个 base segment，近期 delta 位于有界有序 memtable；持久 sorted run、多 segment streaming checkpoint 与 compaction 是后续格式/Manifest 演进，不得绕过 WAL 真相。

## 兼容

新建 checkpoint 写 Base Manifest/segment v2；reader 仍能打开 Base v1 JSON checkpoint，并只在下一次显式 checkpoint 写入新 v2 generation，绝不原地改写。reader 遇到未知 major 或 required feature 时 fail-closed。格式变更需要 golden fixture、旧版本只读和故障点矩阵。自更早单 WAL 预览格式的在线迁移和已 checkpoint WAL 回收尚未启用，两者在专用迁移/保留策略落地前保持 fail-closed。
