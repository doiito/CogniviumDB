# ADR-0058：Checkpoint 恢复包与 WAL 安全保留

- 状态：Accepted；设计先于实现
- 日期：2026-09-10
- 前置：ADR-0042/0048/0052/0054/0055/0056/0057

## 问题、目标与实施顺序

WAL 目前完整保留提交 1..H。ADR-0057 去掉了恢复时的全量 payload 对照，但仍必须两遍读取完整 WAL；直接按最新 Base 或局部范围水位删除日志会同时破坏 State 重建、历史、幂等、Catalog 与 Outbox。storage 的 durable delta 水位证明记录已物化，却不提供按 commit 顺序重放业务状态的物理布局；现有 `system:wal-record:{seq}` 按字符串排序，10 位于 2 之前，启动时不能顺序 apply。逐序号点查会把恢复变成 HDD 随机 I/O，全量内存排序又违反预算。

因此增加独立、顺序、不可变的 checkpoint recovery pack。实施顺序固定为：共通 forwarding 摘要 writer → 独立 recovery-pack provider/格式/故障测试 → WAL Manifest v3 retention anchor → Engine checkpoint 交叉证明与原子切换 → 恢复/verify/备份 → 进程/E2E/性能/双原生门禁。每一层先通过自身测试再接入上层。

本 ADR 不允许因空间压力跳过证明，不把 range checkpoint、ANN/全文水位或内存 State 当作可回收依据。首期只在 Engine 全库 checkpoint 的目标等于当前 WAL/State head 时推进锚点；后台自动策略、远端归档/CDC lease、PITR 时间窗、legal hold 和多副本确认继续是后续生产要求。

## 模块与格式边界

新增独立 `recovery-pack-local`，只依赖 common/serde、可选的轻量 codec 与测试工具，不依赖 Engine、storage、WAL 或索引实现。API 消费连续 `(commit_seq, canonical durable-record bytes)` 并返回不可变 `PackDescriptor`；reader 逐条 visitor，不收集业务记录。Engine 负责 JSON 语义和 checkpoint 对照，provider 只负责物理顺序、预算、校验与持久发布。

恢复包格式 v1 全部使用显式 little-endian、固定宽度和 checked 算术：

- 固定文件头声明 magic/version/header bytes、flags、目标 page decoded bytes、首末提交、记录数及保留字段；未知 flags/非零保留字段拒绝。
- body 为连续 page。page header 包含版本/codec、header CRC、encoded/decoded 长度、首末提交、记录数、encoded CRC 和 decoded CRC。decoded page 是连续 record frame：commit seq、payload length、payload CRC、保留字段、payload。帧和页均严格连续，无 gap/duplicate/尾随字节。
- 普通页 decoded 目标 64 KiB；单条记录超过目标时形成 dedicated page，仍受默认 64 MiB 单记录和显式解压上限约束。不能为了固定页偷偷拆分 JSON 记录或无限分配。
- 文件末尾不内嵌可伪造的“自我摘要”；发布 descriptor 保存完整文件 bytes/BLAKE3、首末提交、记录数、格式及 codec policy，WAL Manifest v3 绑定该 descriptor。reader 同时验证完整文件摘要、所有 header/encoded/decoded/payload CRC、尺寸与覆盖。

CRC 保持 CRC-32/ISO-HDLC，并使用现有 common `auto/portable/hardware` adapter；持久值与 CPU 架构无关。BLAKE3 是文件身份/防误绑定，不冒充签名认证。默认 codec 为 Raw；`adaptive-zstd-level1` 仅逐页在压缩后满足明确节省阈值时使用，否则标记 Raw。解压前检查 decoded 上限和 `decoded <= max(encoded * ratio, page target)` 的膨胀约束。是否将 adaptive 作为部署默认必须由真实 HDD、x64/ARM64、可压缩/不可压缩和恢复 P99 对照决定，本 ADR 不切换数据库默认值。

## 有界发布、路径和故障语义

配置限制单记录、普通/专用页、总 records、总文件 bytes、目录 entries、文件名及解压比例；所有累加 checked。writer 只保留一个 decoded page、一个 encoded page、单条调用 payload 和固定 I/O 缓冲。调用者必须先按最坏单记录展开完成准入；provider 不复制全部输入。

恢复包目录由数据库独占，拒绝链接、特殊文件、非规范保留名和超限 entries。文件名使用单调 pack id，不复用失败输出；临时文件 create_new，写入时通过 forwarding BLAKE3 writer 计算实际字节，flush/sync_all，使用 no-replace link 安装最终不可变文件，删除临时项并 sync 目录。descriptor 只在最终文件和目录同步后返回。Error/unwind/exit 可以留下未引用文件，不能返回成功；启动在持久根验证完成后隔离/回收 orphan。恶意本机 namespace 竞争不在支持范围，数据库内核锁与受信任目录仍是前提。

故障点覆盖目录/临时创建、各 header/body 写入、压缩、flush、file sync、link、临时删除和目录 sync。短读/短写/Interrupted/WriteZero、ENOSPC/权限错误、panic/独立 exit 均不得发布 WAL retention anchor。恢复包失败不能撤销已完成的 storage checkpoint，也不能阻止原完整 WAL 在受控重开时恢复。

## Checkpoint 与 WAL v3 原子协议

WAL Manifest v3 新增 `retention_anchor`：checkpoint commit D、pack 相对身份/bytes/BLAKE3/format/record count/首末提交。v1/v2 没有该字段，语义为 anchor=0、完整 WAL 从 1 开始。Manifest 仍保存 retained sealed/current 的连续范围；v3 首个 retained frame必须从 D+1 开始，摘要链从 retained 集合重新以 `previous_digest=null` 建根。`recovered_head` 是 anchor D 加 retained frames 数，空 tail 仍报告 head D。

全库 checkpoint 在既有 commit lock 内执行：

1. 固定当前 State/WAL head H，要求健康且目标 checkpoint=H；storage 完成 BUILD→VERIFY→FSYNC→Manifest publish，获得完整 durable coverage。
2. 顺序扫描当前权威 WAL/旧 pack+tail，写 recovery pack 1..H，并建立 ADR-0057 有界指纹表；顺扫 storage snapshot 的 durable_record 行，逐条核对物理身份/schema/commit/规范化指纹、唯一性及恰好 1..H。任一失败保留旧 WAL 根。
3. recovery pack 自身只读重开并完整验证；创建并 sync 新空 WAL current，预检 Manifest/目录容量，然后原子发布 v3 Manifest：anchor=H、retained sealed 为空、current 从 H+1 开始。Manifest sync 和 WAL 目录 sync 完成后安装内存状态。此时旧 WAL/pack 已不可达但仍存在。
4. 最后删除旧 Manifest 已不引用的 WAL segments/recovery packs，并 sync 各目录。删除失败只形成可观测的 physical pending debt，不撤销已经持久的逻辑切换；达到目录/空间硬限时后续 checkpoint/写入背压。不能在新 Manifest 持久前删除任何旧根。

进程在步骤 1 后退出：旧完整 WAL + 新 storage 合法；步骤 2 后退出：新 pack orphan、旧 WAL 合法；步骤 3 Manifest replace 前退出：旧 WAL 合法，新 current/pack orphan；replace 后退出：新 pack+新 current 合法，旧文件 orphan。错误发生在 replace 后但内存安装前时 writer 进入 recovery-required，受控重开选择唯一持久 Manifest。测试必须同时模拟持久新/旧 Manifest 两个崩溃分支，不能把进程 exit 等同于物理断电。

## 启动、校验与备份

启动先读取 WAL Manifest 取得 anchor descriptor，完整验证 pack 并将 pack 1..D 与 WAL D+1..H 的规范化指纹放入同一个有界序号表；再顺扫 storage checkpoint 直到其完整 durable head S（D<=S<=H）并核对 1..S。重放阶段先按序 visitor pack，再按序 visitor WAL tail，构建 State；仅对 seq>S 的 WAL 记录执行 storage publish。任何三方不一致拒绝 ready。旧 v1/v2 路径等价于空 pack、anchor=0。

`verify` 同样消费 pack+tail，transaction_count/head 仍是 H，不把“当前 WAL 文件只有尾部”误报为较小数据库。metrics 分开记录 pack records/bytes/pages/raw/compressed/CRC 与读取遍数、retained WAL records/segments/bytes、anchor、GC pending/deleted；不把软件计数冒充设备 I/O。

backup 在同一 commit lock 下 pin 当前 pack descriptor、WAL Manifest/retained files、storage lease 和索引 generations。先复制 pack，再复制 retained WAL/其他文件并逐文件核对固定摘要；目标验证必须证明 pack 1..D + WAL D+1..S 连续且 storage durable head 位于范围内。旧备份继续按 anchor=0 验证。恢复目标首次 `Database::open` 前仍执行独立只读文件 Manifest 校验；数据库语义恢复另行验证。

远端 WAL 归档、PITR、CDC/索引重放和备份保留将来必须注册各自 lease/连续前缀；在这些 provider 完成前，默认自动删除策略只允许显式声明“不提供上述保留目标”的本地配置，生产模板必须 fail closed。实现 recovery pack 并不自动满足远端 RPO 或时间点恢复。

## 性能设计与门禁

recovery pack 将启动的历史重放变为一个 pack 与短 WAL tail 的大块顺序读取，避免逐 commit 随机点查；代价是 checkpoint 额外顺读、编码、可能压缩和写入 recovery pack，并在首期与 storage durable_record 重复占空间。不能预设总磁盘占用下降；必须分别报告 active、orphan/pending、旧 WAL reclaimed 和 pack bytes。

测试矩阵：0/1/页边界/64 MiB 边界、可压缩/随机/Unicode、2/10 字典序、短 I/O、每 bit header/payload/page/file 损坏、伪造单层 CRC、未知 codec/flags/version、膨胀炸弹、预算/算术溢出；v1/v2/v3、anchor-only、pack+多段 tail、两次 checkpoint、range checkpoint 不推进 anchor、freeze/compaction 后 storage head、历史/幂等/Catalog/Outbox、备份与旧 writer。

逐 publication 点 Error/unwind/exit、旧/新 Manifest 分支、备份/reader pin、启动 orphan 隔离、删除失败债务和磁盘满必须通过。默认/full-feature/production、3000 行、六组 E2E、实际旧 writer、原生 x64/ARM64 与双向备份为硬门禁。

在 `${PERSISTENT_DIR}` 持久介质保存 30 对：原完整 WAL 恢复与 pack+tail 的等价业务结果；checkpoint 创建/持锁时间、pack 编码/校验、恢复 open/verify、文件数/空间与进程 I/O。Raw/adaptive、尾部 0/1/大段、热/冷条件分开。Virtual Disk/ROTA=1 不算真实 HDD；最终还需记录物理 HDD 型号/CMR-SMR/转速/RAID/文件系统/缓存设置，在超缓存规模、1/2/4 GiB cgroup、并发摄取/查询/维护、24h/7d/30d 下验证债务和 P99。没有证据就不启用新 SIMD、io_uring、Direct I/O 或默认压缩。
