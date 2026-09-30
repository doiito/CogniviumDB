# 长稳逐操作延迟证据验证记录

日期：2026-09-30
状态：ADR-0346软件合同完成；production profile、真实物理介质和双原生长时认证仍开放

## 已关闭合同

- 独立`latency`模块交付`binary_significand_4_v1`整数直方图：64个指数×16个significand桶，固定1,024桶，最大相对桶宽
  62,500 ppm；窗口桶为`u32`、authority聚合桶为`u64`，所有count/sum/merge使用checked算术。
- query/write/maintenance三类样本数与十二类OperationCounts存在唯一映射；`process_restart`明确由窗口和进程证据覆盖，不伪装为
  Database调用延迟。零类只有全零编码，非零类验证桶和、首末可达桶、min/max映射、逐桶可行sum区间和窗口上限。
- worker通过独立`worker_latency`适配器在成功逻辑操作边界使用`Instant`计时。ingest的首次提交+同key重放只形成一个write样本；
  current/retrieval/historical分别形成query样本；checkpoint/Full verify/backup/restore形成maintenance样本。失败attempt不发布局部样本。
- `WindowReceipt`升级为v1.1、`SoakEvent`升级为v1.2，二者均为13,312字节；共享`latency_wire`按
  query/write/maintenance固定顺序编码。旧minor、旧长度、短/长stdout、reserved、CRC、BLAKE3和语义不一致全部失败关闭。
- 控制容量从公开`WINDOW_EVENT_BYTES`/`WINDOW_REQUEST_BYTES`计算，不再散落640/768魔数。13,312字节event在30天、5秒窗口下的
  原始上界约6.43 GiB；组合超过128 GiB控制根上限时初始化前拒绝。
- final report升级为v1.1。环境输入已删除availability字段；最终报告只从同一次event authority扫描merge三类直方图，使用固定秩
  `ceil(N*p/100)`产生P50/P95/P99上界。报告重新验证算法、误差、样本数与最终操作聚合，最新run不再产生
  `operation_latency_missing` blocker。
- 项目未正式发布，旧receipt/event/report不迁移、不混读、不建立兼容分支；未知minor在任何控制状态变更前拒绝。

## 正确性与进程证据

```text
cargo test -p cognivium-soak-certification
61 passed; 0 failed; 2 ignored performance profiles

cargo test -p cognivium-soak-process
14 passed; 0 failed

cargo test --bin cognivium-soak
8 passed; 0 failed; 1 ignored performance profile

cargo test --test soak_product_process -- --nocapture
2 passed; 0 failed
```

控制测试覆盖1 ns/u64边界、低指数不可达桶、零类、count/sum/min/max不一致、同桶min/max端点可实现性、u32窗口上限与u64聚合溢出all-or-error、确定性随机4,096样本拆分merge与独立排序oracle、
62,500 ppm上界、三类映射、跨架构golden、旧event v1.1、旧receipt v1.0/768字节、CRC/BLAKE3损坏和报告v1.0拒绝。

workspace持久ext4多进程E2E验证三窗口最终样本为query=9、write=6、maintenance=8；第一次worker已完成业务但收据被丢弃后，重放并
封存的单窗口报告为query=3、write=2、maintenance=2，只包含最终成功attempt。重复report摘要相同，封存后run仍在Database I/O前
返回`SOAK_CONFLICT`。

全仓非功能门禁也在同一源码状态通过：

```text
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-targets --all-features
cargo build --locked --workspace --all-targets --all-features --profile production
./scripts/check-formal-docs.sh
./scripts/check-architecture.sh
./scripts/check-arm64-cross.sh
all passed; ARM64 toolchain: aarch64-linux-musl GCC 14.2.0
```

受影响生产Rust文件最大674行；控制crate测试文件1,913行，全部低于3,000行门禁。ARM64结果是完整workspace的交叉编译证据，
不替代原生ARM64执行或性能认证。

## 性能证据

测试均在`/dev/sdd1[/ai-test/project_report/td_agent]`的持久ext4执行，没有使用`/tmp`、tmpfs或ramfs。设备报告`ROTA=1`且model为
`Virtual Disk`，所以结果只关闭软件成本门禁，不冒充独占物理HDD。

### 每操作采样成本

production profile、x86-64、30个交替样本，每个样本100,000次空逻辑操作。计时器和O(1)记桶的instrumented P95为36 ns/op，扣除
空基线后的P95仍为36 ns/op，低于5,000 ns/op门槛。空基线按整数ns/op显示为0，报告同时保留每臂总纳秒，避免丢失亚纳秒均值事实。

- 报告：[2026-09-30-soak-latency-recorder-x86-64.json](performance-reports/2026-09-30-soak-latency-recorder-x86-64.json)
- SHA-256：`577804ed5fd20d981f656c0b5cdf88e83dc46d008b6bcc28a2cacd38c86b56aa`

### 13 KiB event耐久发布

production profile、x86-64、30次连续真实`SoakStore::append`；每次包括13,312字节event编码/验证、create-new pending、write、file sync、
hard-link no-replace、目录sync及pending清理。P50/P95/P99分别为50.425901/75.626203/117.263203 ms，P95低于250 ms软件门槛。

- 报告：[2026-09-30-soak-latency-event-publication-x86-64.json](performance-reports/2026-09-30-soak-latency-event-publication-x86-64.json)
- SHA-256：`0eccdc6139158312cf7e92826c8155cf181b80e40a783a569c291bcd732a93fe`

该延迟包含虚拟持久盘sync，不能推导目标物理HDD/NVMe SLA；它证明固定直方图没有绕过现有耐久发布协议，且在当前软件门槛内。

## 仍开放

- `core-durable@1.0`仍只允许Smoke；Memory、Graph、index、retention、capacity、credential和fault完整production profile未交付。
- leaf-device物理计数、独占物理HDD/NVMe、cold/warm/mixed干扰、原生ARM64实跑和24小时/7天/30天证据仍需执行。
- 双槽加速状态及状态发布故障矩阵已由ADR-0347/0348交付；逐业务持久kill矩阵、真实near-full/ENOSPC、报告签名/SBOM和跨架构报告聚合仍开放。
