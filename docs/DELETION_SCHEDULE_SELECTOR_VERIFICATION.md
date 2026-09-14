# Deletion Schedule 固定 Head 选择器验证记录

- 日期：2026-09-14
- 设计：ADR-0159
- 状态：domain/due range与固定head选择器已实现；自动worker、逐operation I/O receipt和实际物理provider未完成

## 已实现

六个物理域各自使用不相交的半开Resource ID范围。普通cutoff以上一毫秒的固定宽度有序编码形成upper，
最大`i64` cutoff使用下一domain前缀，避免字符串哨兵和架构相关比较。选择器通过ADR-0158的Storage range page
直接lower-bound seek，不扫描Engine State、完整Storage type或WAL。

选择器只在commit guard内捕获一致的Engine/Storage head与不可变snapshot，随后在锁外执行HDD I/O。每个range row
严格验证type/schema/key/physical commit，并在同snapshot精确点读Deletion Ledger，核对tenant、Deletion ID、source
commit、revision、revision commit和无proof的Pending obligation。hold或任一漂移按corruption失败关闭。

请求硬限制candidate、schedule materialized bytes、Ledger validation logical bytes和deadline。候选输出内存通过
进程retained-memory父池预准入；Ledger逐项验证，不保留完整record集合。Storage page byte超限作为可重试
`STORAGE_LIMIT`，Ledger累计超限作为可重试`DELETION_SCHEDULE_LIMIT`，均不返回部分page。

## 自动化证据

~~~text
cargo test -p cogniviumdb engine::deletion_ledger::schedule::tests --lib
cargo test -p cogniviumdb \
  engine::retention_runtime::tests::persistent_artifact_is_scrubbed_caught_up_installed_and_reused_without_second_open \
  --lib
cargo clippy -p cogniviumdb --all-targets --all-features -- -D warnings
~~~

验证覆盖：

- 六域普通/最大cutoff只包含本域，cutoff少1不包含boundary，逻辑域与非正cutoff拒绝；
- 真实Retention事务产生的Cache schedule在固定head返回一个revision-1候选；未到期range为空；
- schedule页少量byte与Ledger验证少量byte分别在无结果时可重试失败；
- 未注册provider失败不改变候选与Ledger；注册测试provider并ack后，Cache range为空、其余五域推进revision 2；
- 既有E2E继续证明WAL、restart和backup restore后的Ledger/schedule一致性。

## 开放硬门禁

- 自动worker的per-candidate当前head复核、并发skip、退避/next-at重排、部分进度receipt与低基数指标；
- range与point读取的并发安全逐operation source/group/logical/backend/device-I/O收据；
- authority/WAL/index/cache/lease/backup六个实际proof provider及其故障、hold和恢复矩阵；
- 原生x86-64/ARM64与真实CMR/SMR HDD cold/warm、1/4/16并发、P95/P99和长期维护债务。

当前验证目录是持久ext4但设备为Virtual Disk，因此不作为物理HDD性能结论；未使用`/tmp`或tmpfs结果裁决。
