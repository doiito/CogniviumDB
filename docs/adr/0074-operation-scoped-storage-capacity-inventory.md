# ADR 0074：操作级 Storage 容量清单与单遍输出准入

- 状态：Implemented
- 日期：2026-09-11
- 关联：ADR-0028、0048、0051、0053、0059、0071～0073；HDD metadata 放大、checkpoint/compaction 发布

## 背景与问题

现有输出在每次创建 staged Base/Run 前、hard-link 发布前及 Manifest 切换前调用 `ensure_output_space`。该函数为得到受管 bytes/entries，每次都遍历 storage root 与 quarantine。单文件 freeze/compaction 至少重复两次，multi-Base checkpoint、history augmentation 和 range checkpoint 会随输出段数重复；`next_generation` 又独立扫描一次 root。

这在热缓存上只是用户态与目录遍历成本，在机械盘长目录、缓存压力或并发维护下却会形成 `O(outputs × directory entries)` 的 metadata 放大。ADR-0073 使每一遍扫描内存有界，但没有减少遍数。增加持久 capacity ledger 会引入新的 crash authority：必须证明它与 Manifest、staging、orphan、quarantine、部分 purge 和外部故障后的实际 namespace 一致；当前没有必要为消除同一 maintenance critical section 内的重复读取承担该格式和恢复复杂度。

## 决策

### 操作级清单，不增加持久权威

在持有 storage maintenance mutex 且完成本次 best-effort reclaim 后，建立一个 `OutputInventory`。它用一次受 governor 与 metadata-memory 管理的流式扫描同时取得：

- storage root 与 quarantine 的受管物理 bytes 和 entry 总数；
- root 中活动、orphan 与 staged Base/Run 名称占用的最大 generation；
- 该操作后续输出准入的内存态基线。

清单不是文件格式、不写盘、不开第二个 WAL，也不跨 maintenance guard 缓存。进程崩溃或操作失败时直接丢弃；下一次操作从已验证的实际 namespace 重建，因此不需要恢复或修复 ledger。维护 mutex 保证 CogniviumDB 自身不会并发改变该目录；可信部署仍禁止外部进程绕过数据库锁修改 namespace。

### 单遍 generation 与容量

业务名称解析仍位于 storage publication/lifecycle 边界，通用 `metadata_io` 不认识 Base/Run。根目录 visitor 在每个 64-entry I/O permit 释放后执行 no-follow size 读取并折叠最大 generation；quarantine 只计 bytes/entries。entry 总上限、UTF-8、regular file、quarantine directory 与 checked arithmetic 继续 fail closed。

`next_generation` 从清单的最大占用值 checked `+1` 得到，不再单独遍历 root。130 个 future orphan 仍直接跳到最大值之后；清单建立只扫描 root 和 quarantine 各一次。

### 保守输出峰值与内存态推进

清单复用既有保守公式：

```text
peak_bytes   = current_managed_bytes + maximum_new_file_bytes + max_manifest_bytes
peak_entries = current_managed_entries + 2 + 1
```

两个文件 entry 表示 staged name 与 no-replace hard-link 在 unlink 前的瞬时共存；额外一个 entry/`max_manifest_bytes` 表示 Manifest temporary 与旧 Manifest 的替换窗口。hard-link 不重复增加物理数据 bytes。

每个输出在创建 staged file 前执行一次 `admit_file(maximum_bytes)`。编码完成后先验证实际 bytes 不超过该 admission，再在内存清单中以一个最终文件、实际 bytes 推进；随后才执行 hard-link/unlink 发布。所有可能失败的计数、上限和溢出检查必须早于 namespace mutation。若发布或重开失败，本次操作立即结束并丢弃清单；遗留文件由现有 recovery fence/orphan 协调处理。

下一个输出的准入使用已推进的实际 bytes/entries，不再扫描目录。Manifest 切换前执行常数时间 `admit_manifest`，验证当前清单加 Manifest 最坏临时峰值。旧活动文件在 Manifest 安装后只是 retired，未立即从清单扣除；这是保守计费，回收由后续实际扫描重建，不会提前释放空间。

### 生命周期与调用边界

- freeze/单次 compaction：reclaim 后建立一次清单，完成 output 与 Manifest 准入；
- global checkpoint/history：一个清单贯穿所有 Base、可选 residual Run 与 Manifest；
- range checkpoint：一个清单贯穿所有 relocation/rewrite/residual 输出与 Manifest；
- `compact_until_stable` 的每个 compaction iteration 在其前置 reclaim 后建立新清单，不跨会改变 quarantine 的 reclaim 复用；
- maintenance metrics 仍独立扫描实际 namespace，不能用旧操作清单冒充当前观测；backup 文件集合仍以 Manifest authority 为准。

`BasePublishContext` 持有 `&mut OutputInventory`，把逐段准入和实际推进集中在 writer 共通路径。单文件 Run 与 residual writer 也必须显式推进；不允许调用者只跳过扫描而不更新清单。

### 可观测性

storage/Engine metrics 增加 operation inventory `scans_total`、`admissions_total` 和 `reused_admissions_total`。一次清单中的第一次输出/Manifest 检查记 admission；后续不重新扫描的检查记 reuse。计数使用饱和原子，不进入正确性决策。设备 governor 的 metadata completion 仍是实际 I/O 证据。

## 正确性与故障语义

- 清单建立期间只读取；任何类型、limit、memory 或 I/O 错误不得创建/rename/remove 文件。
- admission 失败返回既有可重试 `STORAGE_BACKPRESSURE`；metadata memory/设备拒绝保留各自稳定 code。
- actual output 超过已准入 maximum 是 `STORAGE_LIMIT`，必须在 hard-link 前失败并由 staged owner 清理。
- 清单只增加已形成输出，不根据“计划退休”提前扣减旧文件；磁盘满/延迟写回仍由实际 I/O 错误和 publication fence 处理。
- Manifest pointer replace 后的错误、reader lease、部分 purge、双目录 sync、recovery-seal-before-GC 均不改变。
- 本优化不以清单防御绕过文件锁的恶意本机进程；现有 trusted namespace 与 symlink/no-follow 规则继续适用。

## 验证门禁

- 空/边界/4,096-entry root+quarantine：单遍清单的 bytes、entries、generation 与独立全量 oracle 一致；非 UTF-8、symlink、special、unknown entry 和总量超限 fail closed。
- admission 在 byte/entry exact boundary 接受、`+1` 拒绝；多输出按实际小文件推进，不能按 maximum 永久占用，也不能遗漏 staged/link/Manifest 峰值。
- 编码超 admission、stage/link/remove/reopen/Manifest 各错误和 unwind 不安装新内存 view；下次操作从 namespace 重建并正确看到 orphan。
- freeze、compaction、multi-Base checkpoint、history 与 range checkpoint 的 Manifest、文件集合、lease、reopen、backup 和空间 backpressure 语义不变。
- 对至少 4 个 Base 输出，生产路径 capacity/generation 的目录 scan 从随段数增长降为一次 root+quarantine inventory；metadata operation 数有硬断言。
- 全 workspace、fault/process、旧格式、六轮 HTTP E2E、正式文档、单文件 3,000 行以及原生 x86-64/ARM64 门禁不得减少。

## 性能裁决

在持久文件系统以 production profile 对相同初始目录和相同输出大小序列做 repeated-scan 与 operation-inventory A/B。使用 0/64/4,096 初始 entries、1/16/128 次 admission，至少 30 对交替样本；两侧检查相同 accept/reject 结果和最终 bytes/entries，记录 latency、metadata completion、进程/physical I/O 与清单内存峰值。

接受条件：16/128 次场景实际 directory scan 不随 admission 次数增长；4,096-entry × 16/128 的配对平均延迟 95% 区间上界必须小于 0，证明重复扫描被实质消除。单次 admission 允许常数时间差异，但不能增加目录 I/O。报告来自 warm cache 时不得声称物理 HDD 收益；真实 HDD cold/warm、前台干扰和原生双架构仍独立认证。

## 不采用的方案

- 不写持久 capacity ledger：当前收益可由 maintenance guard 内的短寿命清单获得，避免新增 crash authority。
- 不只缓存上次 maintenance metrics：其时间点和 namespace generation 不属于当前输出操作，不能作为硬准入依据。
- 不预留 `max_base_segments × max_segment_bytes`：默认上限可能远大于实际输出并导致合法小 checkpoint 被拒绝。
- 不删除 Manifest/staged/link 的保守峰值余量，不依赖文件系统延迟分配或 hard-link 实现细节放松硬门禁。

## 非目标

本 ADR 不实现分级页目录、跨进程 quota、文件系统剩余空间探测、持久 space reservation，也不改变 CRC、压缩、SIMD、`io_uring`、Direct I/O、Manifest 或 Base/Run 格式。

## 实现与证据

- 设计提交：`982b386`；生产实现与 benchmark 提交：`8c84028`。
- `OutputInventory` 由一次 root+quarantine 流式扫描取得 bytes、entries 与最大占用 generation；freeze、compaction、global/history/range checkpoint 全部迁移到操作级复用。
- Base accumulator 在创建 staged sink 前取得不可复制 admission，完成编码后以实际 bytes 推进，再执行 no-replace hard-link；Run 与 Manifest 采用同一顺序。
- storage/Engine metrics 暴露 `storage_output_inventory_scans_total`、`storage_output_inventory_admissions_total` 与 `storage_output_inventory_reused_admissions_total`。自动 freeze/compaction、multi-Base、history 和 range 测试硬断言每个独立维护操作只扫描一次。
- 持久 ext4 production A/B 与适用边界见 [Storage 操作级容量清单验证](../STORAGE_CAPACITY_INVENTORY_VERIFICATION.md)。
