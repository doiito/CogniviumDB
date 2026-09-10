# Checkpoint recovery pack 与 WAL v3 验证记录

日期：2026-09-10。状态：功能链路已实现，产品整体仍为 Partial。设计先于实现，见 [ADR-0058](adr/0058-checkpoint-recovery-pack-and-wal-retention.md)。本记录不把虚拟持久盘、热缓存或单一 x64 主机结果解释为真实 HDD/ARM64 认证。

## 已实现范围

- 独立 recovery-pack provider：固定 little-endian v1 文件/page/record 格式，连续 `1..D` 序号，64 KiB 普通页、最大 64 MiB dedicated record，所有长度与累计使用 checked 算术。
- record、encoded page、decoded page 与 header 使用 CRC-32/ISO-HDLC；完整文件使用 BLAKE3 绑定。Raw 页在声明的 encoded/decoded CRC 相等后只遍历一次 payload；压缩页仍分别验证压缩前后 CRC。文件身份不能替代签名或不可信介质认证。
- Raw 为默认；可显式选 adaptive Zstandard level 1。只有达到节省阈值并满足解压比例限制才持久标记压缩，否则逐页回退 Raw。
- `create_new temporary → flush → file sync → no-replace link → remove temporary → directory sync` 后才返回 descriptor。目录、文件名、普通文件身份、entries、records、record/file bytes 和解压膨胀均有硬上限。
- WAL Manifest v3 保存 provider-neutral retention anchor 与完整 provider descriptor。锚点提交为 `D`，retained WAL 必须从 `D+1` 连续开始，摘要链在 retained 集合重新建根；空 tail 的恢复 head 仍为 `D`。
- Engine 全量 checkpoint 顺序为 storage durable checkpoint、旧 pack+tail 顺序生成新 pack、pack 完整回读、逐 durable record 与 storage snapshot 交叉证明、WAL v3 原子切换、最后物理回收。range checkpoint 不推进锚点。
- 启动证明表允许显式序号起点；pack prefix 与 WAL tail 的实际 allocation 共用一个 `proof_budget_bytes`。先完整校验活动 pack，再协调未引用 pack/WAL orphan；删除或目录同步失败只形成可观测物理债务。
- `verify` 重建 pack+tail 完整业务状态。backup 固定并强摘要复制活动 pack 与 retained WAL，目标发布前再次证明 `1..H` 连续；旧 v1/v2、锚点-only、pack+tail、重复 checkpoint 和旧格式首次切换均保留兼容测试。
- CLI/环境变量显式暴露 pack codec、page、record/file/records、directory、expansion ratio 与 savings 上限。metrics 分开报告 pack/tail、恢复遍数、锚点、回收文件/bytes 与 pending debt。

## 正确性与故障证据

组件测试覆盖空/单条/page 边界/dedicated page、Raw/adaptive roundtrip、序号与所有资源上限、路径与 visitor 失败、每个 header bit/payload 损坏、重算外层 CRC/BLAKE3 后的内层 record CRC、防尾随字节，以及全部 14 个恢复包发布故障点的 Error/Panic 与有效重试。

WAL 测试覆盖 v3 anchor 约束、重新建根、多段 tail/轮转、非法 descriptor 预检、14 个锚点发布位置的 Error/Panic 旧/新根分支、重开追加，以及只删除 Manifest 未引用 segment 的协调器。Engine 测试覆盖 checkpoint/storage/pack 三方逐记录不一致、proof 预算、缺失/损坏 pack、0/12/21 checkpoint、重复锚点、锚点后 9 条 tail、历史/幂等、备份恢复和旧 WAL fixture 切换。

Engine 故障矩阵对 14 个 pack 点和 14 个 WAL anchor 点分别执行 Error 与 Panic，共 56 个分支；每个分支丢弃原实例并重开，只允许完整旧根 `(pack=0, tail=1)` 或完整新根 `(pack=1, tail=0)`。独立进程再对全部 28 个位置执行 `exit(86)`，同时复制 crash namespace 并恢复旧 Manifest，实际分支和建模旧分支均恢复相同提交、历史与幂等键。该测试模拟进程消失与两种持久 namespace，不是设备断电/控制器缓存认证。

## 持久介质性能方法与结果

生产 profile 基准在 `/dev/sdd1` 的 ext4 `/dev-data` 路径运行，不使用 `/tmp`。设备报告 `ROTA=1`，但型号是 `Virtual Disk`，主机为 WSL2/hypervisor、非独占、OS warm cache，故只用于回归和设计选择。x64 `auto` CRC 实际选择 `x86_pclmulqdq`；portable 持久格式兼容由常规矩阵验证，但本轮没有 ARM64 延迟结果。

每个 case 使用相同 256 条、每条 4 KiB 高度可压缩业务数据，先建立相同完整 storage checkpoint，再复制出两个物理根：一个保留完整 WAL，另一个转换为 recovery pack；随后同时追加 0/1/64 条相同 tail。两侧使用相同有界两遍证明和 State 重建，交错 30 对采样并保存 bootstrap 95% CI；另测 30 次 pack 完整 Engine open/verify。storage Raw/adaptive 与 pack Raw/adaptive 组成 12 个 case。

最终 r3：Raw pack 为 1,244,788 bytes；adaptive 为 25,797..25,982 bytes，在该合成可压缩数据上缩小约 97.9%。Raw 的六个相对变化 CI 中三个跨零；storage-adaptive 的 tail=1/64 分别为 `[-19.48%,-9.40%]`、`[-12.16%,-2.65%]`，其余不能证明稳定收益。Adaptive 的 storage-Raw/tail=0 为 `[-17.33%,-1.49%]`，其余五个 CI 跨零或上界接近零。单次 checkpoint 转换为 140.49..371.52 ms，不构成分布或 SLO；pack 完整 open P50 为 23.37..41.36 ms，verify P50 为 5.28..7.89 ms。

r1 使用了“旧的一遍 payload 保留”基线，测到内存换 I/O而不是 pack 相对完整 WAL 的效果，不能用于方案判定；它仍原样归档。r2 修正为同算法配对；r3 再移除 Raw 重复 CRC 遍历并记录硬件内核，是当前决策报告。三轮原始 SHA-256 分别为：

- r1 `6e22871dcc1835b1d1c7ac0efec76f456d29a8985d25234700e667fe20d27bd4`
- r2 `7d62b49a2d49fa682c6f784738373f5b61b977c10039e5de6217d33b67daf5b8`
- r3 `f70df139ad17020d5aafea96272238bc9c4fd04112d568415ae0b3983dc64c90`

[归档目录](performance-reports/2026-09-10-recovery-pack/r3-index.json)按 header 和每 case 拆分，所有文件低于 3,000 行；归档工具对重组后的规范 JSON 做逐值一致比较。三轮运行时仅存在用户工作区 `.gitignore` 两行未提交变更，构建源码对应报告内 `source_commit`，该状态如实记录为 `source_dirty=true`。

## 决策与未完成硬门禁

恢复包解决的是无限完整 WAL 保留、顺序恢复与有界交叉证明，不承诺小数据 warm-cache 必然更快。Raw 继续作为默认，因为当前 adaptive 优势来自单一高度可压缩分布；生产切换必须在目标数据、物理 HDD、冷/热缓存和并发负载上复测 checkpoint 持锁时间、恢复 P99、CPU 与空间。

本路径是大块顺序 I/O，当前证据没有证明 io_uring/Direct I/O 能抵消队列、buffer alignment、页缓存与复杂度成本，因此不启用。除已验证 CRC runtime dispatch 外，不新增手写 SIMD；BLAKE3/codec 的底层优化不改变持久格式。真实 CMR/SMR HDD、断电/ENOSPC/写回错误、1/2/4 GiB cgroup、24h/7d/30d soak、原生 ARM64、x64↔ARM64 双向 pack+backup、远端归档/PITR/CDC/legal-hold lease 仍是硬门禁；这些完成前，产品整体状态不能升级为完成。
