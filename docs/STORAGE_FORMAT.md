# WAL、Manifest 与 Checkpoint 格式设计

状态：Implemented v1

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
│   └── CHECKPOINT-000001.segment
└── LOCK
~~~

CURRENT 在 v1 只包含 `wal/MANIFEST.json` 和换行，用于显式标识 durable truth 入口。WAL Manifest 包含 format、generation、当前 WAL ID、durable head 和 sealed segment 元数据。Base Manifest 独立包含 checkpoint sequence、segment 强摘要与 CRC。WAL 是提交真相，因此两个 Manifest 无需跨文件原子提交；base 只能作为已验证的恢复加速层。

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

## 兼容

新建数据库使用上述 v1 布局。reader 遇到未知 major 或关键 feature 时 fail-closed；未知 optional feature 可忽略但必须保留元数据。格式变更需要 golden file、旧版本只读和故障点矩阵。自早期单 WAL 预览格式的在线迁移和已 checkpoint WAL 回收尚未启用，两者在专用迁移/保留策略落地前保持 fail-closed。
