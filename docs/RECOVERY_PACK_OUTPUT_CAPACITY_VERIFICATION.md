# 恢复包输出设备容量准入验证记录

## 结论

ADR-0108 已实现并通过本地生产门禁。恢复包在任何目录创建、temporary创建和producer消费前取得固定namespace guard；文件内容由独立capacity-aware顺序writer按实际逻辑offset跨越的filesystem allocation unit逐次准入。两者使用数据库同device共享账本和非零紧急余量，未建立恢复包私有空间真值。

软件正确性与持久虚拟ext4的固定成本门禁已关闭。物理机械盘、延迟分配可见性、真实near-full/ENOSPC、完整payload/fsync、混合负载及原生ARM64门禁仍开放，因此本记录不是完整硬件生产认证。

## 实现绑定

- 设计提交：`82f8076`。
- 实现提交：`4da4e97652f3df0f8424604de649dc7babf99a90`。
- 原始报告：[`performance-reports/2026-09-13-recovery-pack-output-capacity-admission-ab.json`](performance-reports/2026-09-13-recovery-pack-output-capacity-admission-ab.json)。
- 报告SHA-256：`c9be847e6762cdf3908dbaf10f1dab4f5ae79a94a17b0b0906eb626e8d3d09e5`。
- 报告生成时除用户已有`.gitignore`外实现源码干净；该文件未进入实现或报告提交。

## 容量合同

发布期guard固定覆盖首次recovery目录、temporary entry和temporary/final hard-link双名字窗口：

```text
namespace_request = 3 × 64 KiB
growth(L, N, unit) = round_up(L + N, unit) - round_up(L, unit)
required_free = shared_reserved + request + emergency_reserve
```

默认emergency reserve为1 GiB且不能为零。`CapacityWriter`位于64 KiB `BufWriter`之下和`GovernedWriter<File>`之上；每次真实内层write之前执行新鲜、受治理的`statvfs`与共享permit，成功短写只按实际字节推进offset。permit在系统write返回后释放，已分配块由下一次`f_bavail`接管，避免整包长期reservation与实际extent双重计费。全部转换、加法和rounding均checked，allocation unit变化失败关闭。

`DEVICE_CAPACITY`在Engine保持retryable Backpressure。storage checkpoint可以已经完成，但容量拒绝不得发布WAL retention anchor或删除旧WAL根；释放竞争owner后相同checkpoint可重试。中途失败可按既有ADR-0058留下未引用temporary，启动reconcile负责回收，容量RAII账本仍立即归零。

## 正确性、故障与集成证据

- 纯计划覆盖allocation unit 1/4,096/65,536，零/边界/跨unit、短写推进及overflow。
- namespace容量拒绝发生在目录、temporary及producer之前；释放共享owner后相同输入成功。
- growth容量拒绝保持稳定retryable code，不返回descriptor或final；允许的temporary经reconcile删除后可重试。
- 全部恢复包publication Error/Panic故障点后共享reservation为零；Raw/Zstandard/LZ4既有固定digest与逐byte输出不变。
- Engine容量竞争用例证明commit/head/ready和WAL retention anchor不变；释放owner后checkpoint成功并生成可恢复pack。
- 旧serde配置取得安全默认；零值在数据库目录创建前拒绝；CLI/env、startup log和Engine metrics已接通。
- workspace all-target/all-feature测试、strict Clippy、架构和正式文档门禁通过；Engine all-feature 148项、恢复包19项及进程exit/恢复/备份/WAL矩阵通过。最大正式Rust源文件2,803行。

## 持久路径A/B

报告在`/dev-data`的`/dev/sdd1` ext4上运行，不使用`/tmp`、`/dev/shm`、tmpfs或ramfs。环境为x86-64 WSL2 Virtual Disk，allocation unit 4,096 B。三个case都模拟一次namespace guard加1,024次顺序增长；每个case30对交替样本，每个arm每样本128次。raw arm执行相同plan与新鲜filesystem观测，governed arm另执行Maintenance metadata admission、共享reservation、专项计数与RAII释放。

| 逻辑形态 | raw P95 wall/CPU | governed P95 wall/CPU | P95 wall/CPU倍率 |
| --- | ---: | ---: | ---: |
| 4 MiB / 4 KiB write | 0.835/0.835 µs | 1.022/1.022 µs | 1.224/1.224 |
| 64 MiB / 64 KiB write | 0.840/0.840 µs | 1.029/1.029 µs | 1.225/1.225 |
| 1 GiB / 1 MiB write | 0.841/0.841 µs | 1.011/1.011 µs | 1.202/1.202 |

全部case通过governed P95小于50 µs且相对raw不超过4倍的门槛。共完成11,796,480次growth和11,520次namespace准入，零拒绝；共享账本11,808,000次admission全部释放，静止reserved为0，峰值为1 MiB。计时区间physical read/write bytes均为0，因此只认证warm metadata、公式和软件账本开销。

复现命令：

```bash
mkdir -p /dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp/recovery-pack-capacity
COGNIVIUM_RECOVERY_PACK_CAPACITY_ROOT=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp/recovery-pack-capacity \
COGNIVIUM_RECOVERY_PACK_CAPACITY_REPORT=/dev-data/ai-test/project_report/td_agent/CogniviumDB/docs/performance-reports/2026-09-13-recovery-pack-output-capacity-admission-ab.json \
cargo test --release -p cognivium-recovery-pack-local \
  capacity::bench::persistent_recovery_pack_output_capacity_admission_ab -- \
  --ignored --exact --nocapture
```

报告路径必须尚不存在，且除允许排除的用户`.gitignore`外源码必须干净。

## 保持开放的硬门禁

- 指定物理HDD上验证write返回后的writer-visible`f_bavail`确实反映延迟分配或保留块，并覆盖受控near-full、真实ENOSPC、写回失败与断电。
- 对Raw/Zstandard/LZ4及不同pack规模执行cold/warm、queue depth 1/2/4、checkpoint与query/ingest/index rebuild/backup干扰，保存块设备read/write、await、队列、fsync、P95/P99、写放大、temporary债务和恢复耗时。
- 原生x86-64与ARM64执行相同公式、故障、格式互换、完整E2E和性能矩阵；本次x86-64虚拟盘结果不能替代ARM64。
- 新压缩默认、自有SIMD、Direct I/O、mmap或`io_uring`只有在目标介质消融证明净收益且不破坏格式、资源和恢复合同时才可启用。
