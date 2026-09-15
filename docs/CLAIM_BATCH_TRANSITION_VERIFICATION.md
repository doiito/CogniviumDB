# Claim 有界原子批量转换验证

日期：2026-09-15
设计：[ADR-0185](adr/0185-bounded-atomic-claim-batch-transition.md)

## 已验证合同

- `POST /v1/knowledge/claims/batch-transitions`只接受1..64个唯一Claim，目标仅为`rejected`
  或`expired`；调用方顺序不进入持久身份，durable项目严格按Claim ID排序。
- 每项CAS、租户、终态和生命周期边，以及Evidence关系总量、storage原子batch行数、字符串长度
  均在commit sequence、storage prepare和WAL之前准入。
- 一个请求只写一个commit、一个WAL record、一个storage `MutationBatch`、一个audit和一个
  Outbox。所有旧Claim版本在同一system-time点关闭，所有新版本在该点开放。
- replay在修改前验证operation、audit、Outbox、全部Claim和唯一开放历史；统计先在影子目录应用
  并验证watermark可推进，history容量预留成功后才进入修改阶段。
- authority projector、retention delta和epoch migration均识别同一durable operation。retention
  分别限制old/new/actual并核对after authority；migration按Claim identity展开单独事件，以便外排
  保持identity排序，而不是把批次当成一个伪对象。
- Rust、Go和Java 8 SDK提供带幂等要求的endpoint helper；HTTP授权、header、成功及重放路径通过。

## 功能与故障门禁

已执行并通过：

```text
cargo check --all-features --all-targets
cargo test --all-features --lib engine::claim_batch_transition_tests
cargo test --all-features --test claim_lifecycle_e2e
cargo test --all-features batch_transition_projects_one_bounded_delta_against_after_authority
cargo test -p cognivium-client
go test ./...  # sdk/go
cargo clippy --all-targets --all-features -- -D warnings
./scripts/check-client-sdk.sh
./scripts/verify.sh
```

覆盖2项成功/幂等/重开、64项边界、65项拒绝、重复、后部stale durable项、storage rows和
retention Evidence上限。失败用例逐次核对commit head、storage head、WAL字节、历史和统计目录
不变。migration测试证明一个batch展开为同commit、不同Claim identity的事件。

完整SDK脚本已在允许loopback的隔离门禁中通过：Rust tests/strict Clippy、Go test/vet/race、Java 8
`-Werror`编译、major version 52和Java mock HTTP负路径均成功。

完整生产门禁随后通过：默认与全特性workspace测试、production profile构建、架构/正式文档检查、
C/C++ ABI与sanitizer、旧写入器WAL兼容、发布故障注入和独立进程崩溃恢复均成功；服务E2E在默认、
adaptive zstd、lz4、portable CRC、blocked Bloom等8组配置下均验证了批量事务的提交、幂等与重启恢复。

## 持久盘因果 A/B

原始30对数据：[raw.json](performance-reports/2026-09-15-claim-batch-transition/raw.json)

基准由`cognivium-claim-batch-bench`和`scripts/bench-claim-batch-hdd.sh`执行。脚本与二进制都拒绝
`/tmp`；每对各建立独立数据库，先完成相同16个Claim摄取（不计时），再交替先后执行16次单项
转换或1次批量转换。每个case用最终commit head和不可见Claim集合做oracle，样本目录随后删除。

| 指标 | 16次单项 | 1次批量 | 批量/单项 |
|---|---:|---:|---:|
| wall中位数 | 259.865 ms | 15.513 ms | 配对中位数0.0543 |
| wall P95 | 637.713 ms | 44.204 ms | 配对P95 0.2211 |
| 平均WAL增长 | 14,893 B | 3,285 B | 0.2206 |
| durable commits | 16 | 1 | 0.0625 |

30/30个配对均为batch更快。进程CPU以`/proc/self/stat` tick读取，多数短batch样本为0 tick，粒度
不足，因此不报告CPU收益。该收益主要来自减少15次durable commit/fsync边界；它不是Claim状态机
CPU算法加速结论。

## 设备与未关闭门禁

测试根位于`/dev/sdd1`上的ext4，挂载为`rw,noatime,nodiratime`；内核报告设备`ROTA=1`但型号为
`Virtual Disk`，宿主是WSL2。因此这是真实持久文件系统结果，不是tmpfs，却不能认证物理CMR/SMR
HDD、独占cache状态或断电稳定性。

发布仍要求：物理HDD cold/warm与干扰矩阵、原生ARM64同功能/格式/性能门禁，以及crash点覆盖
WAL已同步但storage尚未publish的批量恢复。当前实现不因这组结果启用
`io_uring`、Direct I/O、新压缩默认或额外手写SIMD；既有CRC auto dispatch继续独立按架构选择。
