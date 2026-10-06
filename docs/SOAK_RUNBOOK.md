# CogniviumDB 长稳运行手册

日期：2026-10-06
适用范围：`cognivium-soak`的`core-durable@1.1` Smoke 纵向切片

ADR-0377显式索引工作预算使Core profile从1.0更新为1.1，Production Complete从1.1更新为1.2。
旧控制计划仍应保留并使用原绑定源码调查，不可由新profile继续生成认证证据；新实验创建新的专用控制根。
这是工作负载合同版本，不是数据库存储格式升级，数据库仍只使用format 1.3。

## 能力边界

当前命令真实运行CogniviumDB的持久写入、幂等重放、current/historical/Strict retrieval、checkpoint、Full verify、backup及
恢复库独占/只读重开。每个窗口是独立worker进程，监督器只管理认证authority而不打开Database。当前profile有意拒绝
`initial-24h`、`candidate-7d`和`production-30d`，所以任何输出都只能是`smoke_only`且`certified=false`。不要把短Smoke、
Virtual Disk、交叉编译或云主机结果解释为正式长稳、物理HDD或双原生认证。

## 构建与目录

先构建production制品：

```bash
cargo build --locked --profile production --bin cognivium-soak
```

准备四个绝对、规范、互不重叠的专用根。`control`必须尚不存在；其余三个目录必须已存在且为空。正式等级还会拒绝`/tmp`、
`/dev/shm`、tmpfs和ramfs；Smoke允许这些介质但会明确标记`volatile_test_only=true`。

```bash
mkdir -p /srv/cognivium-soak/database
mkdir -p /srv/cognivium-soak/backups
mkdir -p /srv/cognivium-soak/restores
```

生产运行应将这些路径放在受控专用卷，限制操作系统访问权限，并让backup/restore容量与Database容量相互独立。不要复用现有
数据库、备份或用户数据目录。

## 初始化冻结计划

`--revision`只接受40或64位小写十六进制。干净源码使用实际提交摘要；开发工作树必须显式给`--dirty`。示例冻结三个窗口：

```bash
target/production/cognivium-soak init \
  --control-root /srv/cognivium-soak/control \
  --database-root /srv/cognivium-soak/database \
  --backup-root /srv/cognivium-soak/backups \
  --restore-root /srv/cognivium-soak/restores \
  --revision 0123456789abcdef0123456789abcdef01234567 \
  --dirty \
  --tier smoke \
  --min-windows 3 \
  --max-events 3
```

初始化在打开Database前冻结plan、workload、运行时配置摘要和当前格式集合；这些输入之后不可原地修改。失败时应保留控制根供
调查，不要手工删除pending、event、diagnostic、request或`state/authority`文件来“修复”证据。PLAN v1.1还冻结
`--authority-max-tail-records`、`--authority-full-rescan-records`和`--authority-full-rescan-ms`；默认分别为4,096条、
32,768条和24小时。它们限制加速状态落后时的重放量及强制完整复核周期，初始化后不能放宽。

## 运行、限步与恢复

运行到冻结计划的边界：

```bash
target/production/cognivium-soak run \
  --control-root /srv/cognivium-soak/control \
  --database-root /srv/cognivium-soak/database \
  --backup-root /srv/cognivium-soak/backups \
  --restore-root /srv/cognivium-soak/restores
```

运维演练可加`--max-attempts 1`，每次只推进一个attempt。非零退出后先保存stderr和宿主日志，再用同一制品、四根和环境allowlist
重新执行相同`run`命令；已发布请求字节和稳定业务身份会被复用。不要直接调用隐藏的`worker`子命令，也不要通过
`--worker-program`替换产品worker；该选项仅供进程故障测试。

默认清空worker环境。只有确实需要的非secret变量才可用`--inherit-env NAME1,NAME2`显式传递；凭证不得进入命令行、控制文件、
stdout或可提交报告。worker成功stdout是固定二进制收据，不是面向运维的文本接口。

每条监督器JSON包含`authority_recovery`：`unchanged_state`表示双槽状态、终端锚点和下一成员边界一致；`tail_replay`表示从合法
旧槽重放了有界后缀；`full_scan`表示从原始authority重建。后两者不是自动故障，但若频繁出现应检查异常退出、介质和控制根变更。
状态只是可丢弃加速数据，禁止根据它跳过`inspect`或最终`report`。

## 最终报告与封存

达到冻结窗口数并确保最后窗口执行Full verify后，使用完全相同的四根生成最终报告：

```bash
target/production/cognivium-soak report \
  --control-root /srv/cognivium-soak/control \
  --database-root /srv/cognivium-soak/database \
  --backup-root /srv/cognivium-soak/backups \
  --restore-root /srv/cognivium-soak/restores
```

命令不打开Database；它与监督器争用同一个非阻塞独占锁，在锁内重新验证完整event/diagnostic authority，写入
`control/report/FINAL.json`并封存run。发布使用content-addressed pending、文件sync、精确回读、hard-link no-replace和目录sync；
重复执行返回同一报告，不覆盖原字节。封存后`run`和内部worker会在Database I/O前拒绝；需要增加窗口时必须在report前完成，不能
删除`FINAL.json`继续原run。

当前普通构建没有注入可验证源码revision，报告会包含`build_revision_unverified`。正式构建必须由受控发布流程显式设置
`COGNIVIUM_BUILD_REVISION`和`COGNIVIUM_BUILD_DIRTY=false`后构建，并确保与`init --revision`一致。BLAKE3 seal只提供完整性，当前不
冒充制品签名。Virtual Disk、rotational位、交叉编译和进程backend字节都不会被解释为物理介质证据。

## 只读检查

监督器未持有写锁时，可执行：

```bash
target/production/cognivium-soak inspect \
  --control-root /srv/cognivium-soak/control
```

`inspect`会重新验证不可变身份、全部event/diagnostic摘要链、head连续性、操作覆盖和唯一尾部pending，不发布、不清理、不打开
Database。重点检查`event_count`、`diagnostic_count`、`database_head`、`pending`、`report`、`decision`、`eligible`和
`certified`。`eligible`只表示事件聚合达到计划门槛；`certified`只在合法sealed报告的全部证据门禁通过后为true。当前profile的合法
完成结果仍为`decision="smoke_only"`、sealed report与`certified=false`。

## 当前发布阻断项

业务持久边界的软件Error/panic/Exit/SIGTERM/SIGKILL矩阵已由ADR-0349关闭；其验证不等价于硬件断电。
完整production profile、真实near-full/ENOSPC、硬件断电、原生x86-64与
ARM64长时运行、独占物理HDD/NVMe及leaf物理计数、报告签名以及真实24小时/7天/30天证据尚未关闭。详见
[根长稳Worker验证记录](SOAK_PRODUCT_WORKER_VERIFICATION.md)和
[长稳认证控制面验证记录](SOAK_CERTIFICATION_VERIFICATION.md)、[双槽加速验证记录](SOAK_AUTHORITY_ACCELERATOR_VERIFICATION.md)、
[业务持久边界验证记录](SOAK_BUSINESS_BOUNDARY_VERIFICATION.md)、[最终报告验证记录](SOAK_FINAL_REPORT_VERIFICATION.md)。
