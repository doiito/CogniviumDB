# 长稳Authority双槽加速验证记录

日期：2026-10-01
状态：软件路径及状态发布故障矩阵完成；物理HDD与双原生长期认证仍开放

## 已关闭合同

- PLAN使用唯一v1.1，以`max_tail_records`、`full_rescan_records`和`full_rescan_active_ns`冻结尾部重放与完整复核上限；
  三项均非零且受authority总记录上限约束。
- 共享`AuthorityProgress::apply_event/apply_diagnostic`同时服务完整扫描、append与后缀重放，不维护第二套较弱聚合器。
- `state/authority`只有两个固定1,024字节slot；wire绑定run、PLAN、WORKLOAD、generation、前驱完整摘要、聚合、复核水位和
  两个目录stamp，并使用CRC-32、BLAKE3及全零reserved。generation独立于authority计数并按奇偶选择slot。
- 初始化、event/diagnostic发布、pending协调和重开均遵循authority先耐久、状态后发布。状态缺失、截断、损坏、落后或槽链
  不一致时从合法旧槽重放有界后缀，或完整扫描原始authority后重建；状态永远不是认证authority。
- 未变化重开验证目录stamp、终端event/diagnostic锚点和规范下一成员边界后直接恢复。监督器JSON以
  `authority_recovery=unchanged_state|tail_replay|full_scan`公开低基数恢复来源。
- 长期打开的store在每次`aggregate()`检查stamp与PLAN复核门槛；普通路径为O(1)。`inspect`和最终`report`保持完整
  namespace与内容扫描，因此旧文件原地损坏不能被加速状态用于签发证书。
- 所有新增生产模块远低于3,000行且crate继续`forbid(unsafe_code)`；未引入mmap、Direct I/O、异步runtime或架构专用实现。

## 功能与故障验证

`cognivium-soak-certification`当前结果为61 passed、0 failed、2 ignored performance profiles；
`cognivium-soak-process`为14 passed、0 failed；根进程E2E为2 passed。专项覆盖：

- PLAN策略零值/越界与旧minor拒绝，plan/event/state跨架构固定golden；
- 空链、未变化双槽、缺失/损坏最新槽、双损坏槽、unknown成员、错误权限、symlink；
- 槽位奇偶错误、非相邻generation、错误前驱摘要、generation溢出；
- 旧event损坏可由完整`inspect`发现，状态不能令认证读取成功；
- 记录数到期触发完整扫描并刷新复核水位；
- ADR-0348的3个损坏双槽清理点和7个后继发布点均通过Error、panic和独立进程`Exit(86)`，共30个case；
  后继矩阵先形成generation 0/1双槽并真实删除已有目标槽，重建case则损坏两槽后从原始authority全扫；
- 每个故障case都验证authority计数/终端摘要、完整`inspect`、同根继续提交及再次重开；7个后继case
  另验证原句柄poison；
- 根监督器三窗口真实进程E2E输出`unchanged_state`且最终authority结果不变。

全workspace执行结果：

```text
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
passed

cargo test --locked --workspace --all-targets --all-features
passed; no failures

cargo build --locked --workspace --all-targets --all-features --profile production
passed

./scripts/check-arm64-cross.sh
passed; aarch64-linux-musl GCC 14.2.0, full workspace/all targets/all features

./scripts/check-architecture.sh
ARCHITECTURE PASS

./scripts/check-formal-docs.sh
FORMAL REFERENCE PASS
```

ARM64结果是交叉编译，不替代原生执行、性能或掉电恢复。

## 持久盘30对消融

原始JSON：
[2026-10-01-soak-authority-accelerator-x86-64-persistent-ext4.json](performance-reports/2026-10-01-soak-authority-accelerator-x86-64-persistent-ext4.json)，
SHA-256 `9d2808898a9c39acfbf8c058373cbf0723d979d58d8d9ea5b8064131998e3ffd`，绑定实现提交`dfc56c4`。

production profile在`/dev-data`持久ext4路径创建128个13,312字节event；每个case执行30对交替顺序，逐次要求聚合完全相同。

| 对照 | 加速P50/P95 | 全扫P50/P95 | P50加速 | 中位read syscall |
|---|---:|---:|---:|---:|
| clean reopen / full inspect | 65.2/112.0 µs | 3.534/6.042 ms | 54.2× | 16 / 266 |
| aggregate / full-scan oracle | 1.4/1.8 µs | 3.489/3.536 ms | 2,492× | 4 / 260 |

设备报告`ROTA=1`且型号为`Virtual Disk`，所有case的`physical_read_bytes`均为0，说明内容命中OS cache。因此只裁决
O(1)软件路径与read syscall缩减，不把结果称为物理HDD冷读带宽或长期SLO。

复现命令：

```text
COGNIVIUM_SOAK_AUTHORITY_PERFORMANCE_ROOT=<persistent-root> \
COGNIVIUM_SOAK_AUTHORITY_PERFORMANCE_REPORT=<new-absolute-json> \
COGNIVIUM_SOAK_AUTHORITY_IMPLEMENTATION=<clean-implementation-sha> \
COGNIVIUM_SOAK_AUTHORITY_PROFILE=production \
cargo test --locked --profile production -p cognivium-soak-certification \
  tests::persistent_authority_accelerator_profile -- --ignored --exact --nocapture
```

## 保持开放

- 原生x86-64与ARM64上的相同golden、尾部恢复及长时运行；
- 独占物理HDD/NVMe的cold/warm/mixed、前台/维护干扰、P95/P99与真实leaf计数；
- 完整production业务profile、near-full/ENOSPC、24小时/7天/30天认证；业务持久边界软件矩阵已由ADR-0349关闭；
- 真实断电、设备写缓存丢失与文件系统崩溃注入；已通过的独立进程exit不具备这些语义。
