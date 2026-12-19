# 不可变长稳最终报告与封存验证记录

日期：2026-09-30
状态：Smoke最终报告软件合同完成；production profile与真实介质/时长认证仍为Partial

## 已关闭合同

- `cognivium-soak report`重新验证四个规范根及冻结Database配置，不打开或恢复Database；完整authority扫描、完成判定和发布位于与
  supervisor相同的非阻塞独占锁周期，消除inspect后发布竞态。
- `FINAL.json`是最大128 KiB的typed canonical JSON，严格拒绝unknown/duplicate/trailing/noncanonical字段，body BLAKE3与
  domain-separated seal绑定schema和规范body；完整文件另有稳定摘要。
- `report/`只允许`FINAL.json`与一个`FINAL-<digest>.pending`。发布使用create-new、短写安全write-all、file sync、精确回读、
  hard-link no-replace、两次目录sync；完整pending可续接，截断owned pending可安全重建，final+pending只清理相同字节。
- final或pending存在即fence普通SoakStore writer和worker身份读取；final损坏、unknown成员、symlink、multiple/mismatched pending
  零删除失败关闭。`inspect`保持共享锁与零协调，返回unsealed/pending/sealed及报告摘要。
- 单次event/diagnostic内容扫描以固定2048桶整数直方图汇总窗口时长P50/P95/P99上界，同时逐桶merge三类1,024桶操作延迟直方图，
  以checked累计十二类操作、资源首/末/峰值、logical/backend/physical I/O、失败stage与结果分布摘要链；不保存全量event，
  不执行第二次内容hash扫描。
- build.rs记录Cargo实际rustc release/host/commit；运行时safe uname与受限`/etc/os-release`记录原生事实。共通mountinfo解析服务于
  路径准入和报告；sysfs拓扑最多64设备/16层，leaf有序记录major:minor/model/rotational/block size。
- `eligible`与`certified`已经分离。Smoke、dirty/unverified revision、非native、volatile、未验证物理介质/I/O及非production profile
  均形成固定blocker；event v1.2的逐操作延迟不再依赖环境声明，虚拟盘和backend I/O不会被升级为物理证据。

## 自动化证据

```text
cargo test -p cognivium-soak-certification
61 passed; 0 failed; 2 ignored performance profiles

cargo test --bin cognivium-soak
8 passed; 0 failed; 1 ignored performance profile

cargo test --test soak_product_process -- --nocapture
2 passed; 0 failed

cargo clippy -p cognivium-soak-certification --all-targets --all-features -- -D warnings
passed

cargo clippy --bin cognivium-soak --test soak_product_process --all-features -- -D warnings
passed

cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
passed

cargo test --locked --workspace --all-targets --all-features
passed; exit code 0

cargo build --locked --workspace --all-targets --all-features --profile production
passed

./scripts/check-arm64-cross.sh
ARM64 TOOLCHAIN PASS: aarch64-linux-musl GCC 14.2.0

./scripts/check-formal-docs.sh
FORMAL REFERENCE PASS

./scripts/check-architecture.sh
ARCHITECTURE PASS
```

控制测试覆盖规范编码/回读、unknown/duplicate/pretty JSON、任意字节tamper、零事件、最终窗口无verify、未决失败attempt、活跃writer、
完整pending安装、截断pending重建、final+pending清理、幂等重复、封存后SoakStore/worker拒写、unknown成员和report symlink；
ADR-0346再覆盖三类样本数复核、报告v1.0拒绝、直方图merge/溢出和随机排序oracle。

真实进程E2E位于workspace持久ext4：mount source为`${TEST_BLOCK_DEVICE}`，leaf model为`Virtual Disk`。三次独立worker完成Database恢复、
ingest/query/checkpoint/verify及backup/restore后生成final；inspect验证sealed，后续run返回`SOAK_CONFLICT`，重复report摘要相同。该证据
关闭非tmpfs软件流程，不关闭物理HDD性能或介质真实性。

## 尚未关闭

- 完整production业务profile仍须为新增Memory/Graph/index/retention/fault操作提供与ADR-0346相同的成功逻辑边界计时与样本数合同。
- 本机设备为Virtual Disk，physical I/O不可用；外部物理设备清单/attestation、可靠leaf计数、独占HDD/NVMe cold/warm/mixed仍需执行。
- 根构建支持显式revision注入，但正式发布脚本、制品签名/SBOM及跨报告x86-64+ARM64/介质矩阵聚合尚未交付。
- 完整Memory/Graph/index/retention/fault/credential profile、逐持久边界kill、near-full/ENOSPC、24小时/7天/30天真实运行仍开放。
