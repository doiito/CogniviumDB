# ADR 0029：存储文件 Lease、两阶段回收与空间 Admission

- 状态：Implemented
- 日期：2026-09-08
- 上位决策：[ADR-0027](0027-columnar-base-and-delta-store.md)、[ADR-0028](0028-persistent-delta-runs-and-tiered-compaction.md)

## 背景

Manifest v3、自动 freeze 和分层 compaction 已把活动 run 数控制在配置上限内，但每次 Manifest 切换淘汰的旧 Base/run 仍留在数据目录。1m 基准的活动文件约 167 MiB，实际目录为 769 MiB，约 4.4× 放大；持续写入会使历史 generation 无界增长。直接删除旧文件又会破坏 pinned snapshot、并发备份和崩溃恢复证明。

本决策只回收 WAL 派生的 storage Base/run，不回收 WAL。WAL retention 仍需要独立的备份/副本安全水位。

## 决策

### 1. 生命周期模块与状态

新增独立 `storage-local/lifecycle.rs`，负责：

```text
Manifest transition
  -> RetiredFile(binding, retired_generation, Weak<reader>)
  -> lease released
  -> rename base/file to base/quarantine/retired-...
  -> sync source + quarantine directories
  -> grace/budget eligible
  -> unlink + sync quarantine directory
```

`maintenance.rs` 和 `checkpoint.rs` 只描述旧/新 view；共同工具按文件名差集生成 retire record，不在两处复制删除逻辑。Base lease 使用 `Weak<SegmentReader>`，run lease 使用 `Weak<ImmutableRun>`。只要任一 snapshot、维护捕获或其他 reader 仍持有强引用，该文件不能进入 quarantine。

活动文件永远由 Manifest 决定；retired queue 只控制物理回收时机，不能影响可见行、watermark 或恢复 head。内存 queue 丢失不影响正确性，因为启动协调会重新发现未引用文件。

### 2. Manifest 切换顺序

发布顺序保持：

```text
SYNC NEW FILES -> DEEP VERIFY -> ATOMIC MANIFEST + DIR SYNC
 -> INSTALL NEW VIEW -> REGISTER RETIRED WEAK LEASES
 -> RELEASE LOCAL CAPTURE -> BOUNDED RECLAIM
```

Manifest 发布前不得移动旧文件。发布后旧 Manifest 已不再是恢复入口，因此旧文件即使在 quarantine/purge 中途崩溃也不会成为活动数据。内存安装或 retire registration 失败视为进程不可继续的内部错误，不回写旧 Manifest。

### 3. 启动 orphan 协调

成功深度打开活动 Manifest 后，扫描 `base/` 的直接子项：

- `MANIFEST.json`、活动 binding 和 `quarantine/` 是允许集合；
- 不在活动集合中的受管 Base/run/legacy checkpoint 和完整临时文件均视为 orphan，移入 quarantine，绝不自动激活；
- 非 UTF-8 名称、symlink、special file、意外目录或不符合受管命名的文件使协调 fail-closed，避免误删用户文件或穿越边界；
- rename 与两个目录 sync 完成后才计为 quarantined；目标名包含原 generation/name 和冲突安全 nonce；
- 启动协调受最大扫描 entry 数限制，超过上限返回可诊断的 storage limit。

若没有 Manifest，受管数据文件仍是 orphan；新库的空目录不受影响。

### 4. Bounded purge

quarantine purge 同时受以下条件限制：

1. 文件 mtime 早于 `now - quarantine_grace`；
2. 每轮不超过 `max_purge_files`；
3. 每轮累计不超过 `max_purge_bytes`，单文件超过预算时不越界删除；
4. 只处理 quarantine 直接子级 regular file，拒绝 symlink、目录和 special file；
5. 按文件名排序保证相同目录状态产生确定性选择。

生产默认对正常 retired generation 使用零 grace，因为 Manifest 原子切换后没有合法回滚入口且 WAL 可重建；显式损坏取证仍由独立备份流程保留。部署可增加 grace。测试必须覆盖有 lease 不动、释放后 quarantine、预算分批 purge 和进程重启 orphan 协调。

### 5. 空间 admission

配置新增 `max_storage_directory_bytes`、`max_directory_entries`、purge files/bytes/grace。每次构建新 Base/run 前统计 `base/` 与 `quarantine/` 的 regular file bytes/entry，并以 checked arithmetic 按配置允许的最大输出和 Manifest 临时文件保留峰值 headroom；编码完成后再按实际输出复核：

```text
current_managed_bytes + maximum_output_bytes + manifest_reserve <= max_storage_directory_bytes
current_entries + output_files + temporary_entry <= max_directory_entries
```

超过限制返回 retryable `STORAGE_BACKPRESSURE`，不构建文件、不修改 head/Manifest。该逻辑提供应用级上界，不能替代文件系统 free-space 监控；实际 `ENOSPC` 仍作为 I/O 错误 fail-closed，并由下次启动协调清理未引用完整文件。

freeze soft threshold需为一次最大 batch 和一次 compaction output 留 headroom。达到空间 hard limit 时优先执行有界 reclaim/compaction；仍不足才反压。checkpoint 是显式维护操作，空间不足直接失败且保留旧活动 view。

### 6. API 与指标

`LocalStorage::reclaim_storage()` 在 maintenance mutex 下运行一次 lease scan、quarantine 和 purge，返回：retired pending、leased skipped、quarantined files/bytes、purged files/bytes、orphan reconciled。自动 freeze/compaction/checkpoint 在安装后执行一次有界回收；不得启动无界后台循环。

`StorageMaintenanceSnapshot` 增加 retired pending、lease skips、quarantine/purge 累计、managed/active bytes 和 physical amplification。指标不包含 ID、payload 或租户内容。

### 7. 测试与性能门禁

- transition：compaction/checkpoint 后旧文件不再被 Manifest 引用；pinned snapshot 持有时仍在原位，释放后进入 quarantine/purge；
- crash/orphan：模拟“新文件已完成但 Manifest 未切换”、Manifest 已切换但未回收、遗留 temp；重启只激活 Manifest 集合并协调其余文件；
- safety：active file、Manifest、未知文件、symlink、目录永不误删；非 UTF-8 与 entry limit fail-closed；
- bounded：grace、file limit、byte limit、超大单文件、计数/字节溢出和多轮进度；
- admission：输出估算越界不改变活动 view，释放空间后可恢复；实际 publish I/O 失败只产生 orphan/临时清理；
- backup/recovery：回收前后 backup 文件集合一致、恢复结果与 WAL oracle 相同；
- performance：重跑 100k/1m，报告活动/实际 bytes、放大倍数、reclaim 时间和前台 publish/checkpoint 变化；1m 结束后受管目录应接近活动 view + 当次输出 headroom，不再保留全部 132 个历史 run generation。

## 实施记录

2026-09-08 已完成独立 lifecycle 模块、Base/run `Weak` reader lease、Manifest view 差集、确定性 quarantine/purge、启动 orphan 协调、总 entry/bytes admission、显式 backup maintenance lease 和结构化指标。定向测试覆盖 Base/run pinned view、释放后回收、grace、file/byte budget、未知文件、base/entry symlink、非 UTF-8、总 entry 上限、重启 orphan、反压原子性及释放空间后重试。

同日 production 1m 基准在 `${PERSISTENT_DIR}` ext4、块设备报告 `ROTA=1` 的工作盘执行 100 次 freeze、32 次 compaction，过程中删除 128 个历史文件/455,448,562 bytes；纯 run 阶段活动与受管文件均为 175,161,165 bytes。checkpoint 在故意 pinned 四个 run 时峰值为 350,316,629 bytes，释放 lease 后 41,894 µs 回收 175,158,699 bytes，活动与受管文件均收敛到 175,157,930 bytes（1.000×），目录最终只有 Manifest 与活动 Base。100k 显式回收耗时 43,235 µs。该设备由 WSL 报告为 Virtual Disk，结果包含 OS/宿主页缓存，不宣称裸盘或冷缓存 HDD SLA。

## 后果

该决策使 storage generation 的物理空间随活动 view、在途输出和明确 quarantine 预算有界，并保持 pinned reader 与崩溃一致性。代价是每次维护需要安全目录统计和小规模生命周期队列；大规模对象存储 provider 将来应以同一协议实现批量 listing/lease，而不是复用本地路径细节。
