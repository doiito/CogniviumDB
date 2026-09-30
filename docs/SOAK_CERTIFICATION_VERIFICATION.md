# 长稳认证控制面验证记录

## 结论

提交`9bd347a`实现了ADR-0341第2步的独立`soak-certification`控制面基础。它能持久保存冻结计划和不可变窗口事件，
在重开时从事件authority顺序重算链与聚合，并严格区分`smoke`、24小时、7天和30天等级。它不是一次长稳运行证书，
也没有把尚不存在的上一正式版本兼容标记为通过；项目整体“长稳和升级”状态由`Planned`提升为`Partial`。

## 已实现合同

- `plan`固定run ID、源码revision及dirty状态、架构、seed、窗口/间隙/事件/重试/控制字节上限、预期格式集合摘要、
  认证等级和十二类覆盖最小值。非smoke计划拒绝dirty revision、空覆盖或不足以达到等级时长的窗口计划。
- plan为512字节、event为640字节固定小端wire；magic、major/minor、精确长度、reserved全零、payload CRC、
  payload BLAKE3、规范全文件BLAKE3和header CRC逐层失败关闭。golden绑定完整文件字节而非宿主内存布局。
- event绑定run/plan、连续序号、前一event摘要、attempt、数据库head前后值、单调有效时间、墙钟、十二类操作计数、
  十二类资源观察、覆盖位图、oracle/metrics/database identity摘要。语义验证失败不能通过重签外层完整性绕过。
- store只接受固定私有namespace和普通文件/目录；未知成员、符号链接、gap、fork、损坏、尾随、计划/owner漂移均零删除失败关闭。
  每个事件先create-new写入同目录pending、文件sync、完整回读，再用hard link no-replace发布并同步目录。
- 内核文件锁限制单写者。重开只协调一个可证明的尾部pending：未安装的完整下一事件完成发布；已安装且逐字节相同的
  尾部pending仅清理临时名；其他情况保留证据并拒绝打开。
- 同一最新事件可逐字节幂等重试，历史重写或同序号不同内容拒绝。发布进入不确定区后句柄会poison并要求重开协调。
- 权威重开和聚合按固定序号顺序读取，常驻状态与事件数无关；计数与时间全部checked累加。smoke无论运行多久都只能得到
  `SmokeOnly`，生产等级只有事件数、有效时长、覆盖和最大间隙同时满足才得到`Eligible`。
- crate禁止`unsafe`，不依赖Engine、HTTP、索引或存储实现；所有源码文件均低于526行。

## 自动验证

在x86-64开发主机执行：

```text
cargo test -p cognivium-soak-certification
13 passed; 0 failed

cargo clippy -p cognivium-soak-certification --all-targets -- -D warnings
passed

cargo test --workspace --all-targets --all-features
passed; no failures (opt-in physical-media/native-interchange tests remain ignored by their explicit gates)

./scripts/check-architecture.sh
ARCHITECTURE PASS

./scripts/check-formal-docs.sh
FORMAL REFERENCE PASS

CARGO_FEATURE_NO_NEON=1 cargo check -p cognivium-soak-certification \
  --target aarch64-unknown-linux-gnu --all-targets
passed
```

ARM64命令只证明Rust源码和依赖图可为该target编译；`CARGO_FEATURE_NO_NEON=1`用于没有ARM C sysroot的本机交叉环境，
不能替代原生ARM64上的NEON构建、golden执行、进程恢复或性能认证。固定wire golden覆盖plan和event完整字节，专项负例覆盖
损坏、未知版本、截断、尾随、reserved、锁竞争、幂等重试、尾部pending两种崩溃事实、未知成员及符号链接。

## 尚未完成，不能据此宣称

- `cognivium-soak`监督器、每窗口独立Database worker、稳定业务幂等键和真实Knowledge/query/verify/checkpoint/backup/restore负载；
- 双槽加速state、失败attempt诊断、只读最终报告及主机/内核/文件系统/leaf-device/延迟分布证据；
- 每个持久边界的注入Error/panic/独立进程kill矩阵，以及非tmpfs持久盘上的多窗口重启smoke；
- 真实near-full/ENOSPC、daemon credential轮换、静态数据密钥/KMS、24小时/7天/30天运行；
- 当前提交原生x86-64和ARM64、物理HDD/NVMe介质与长期资源/SLO认证；
- 首次正式发布后的真实N-1 producer/consumer、前进迁移和回滚门禁。首次正式发布前该项是
  `not_applicable_pre_release`，不是pass，也不要求恢复分页向量format 1.0～1.2 reader/writer。
