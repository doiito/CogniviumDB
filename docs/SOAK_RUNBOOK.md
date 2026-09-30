# CogniviumDB 长稳运行手册

日期：2026-09-30
适用范围：`cognivium-soak`的`core-durable@1.0` Smoke 纵向切片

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
调查，不要手工删除pending、event、diagnostic或request文件来“修复”证据。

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

## 只读检查

监督器未持有写锁时，可执行：

```bash
target/production/cognivium-soak inspect \
  --control-root /srv/cognivium-soak/control
```

`inspect`会重新验证不可变身份、全部event/diagnostic摘要链、head连续性、操作覆盖和唯一尾部pending，不发布、不清理、不打开
Database。重点检查`event_count`、`diagnostic_count`、`database_head`、`pending`、`decision`和`certified`。当前profile的合法完成
结果仍为`decision="smoke_only"`与`certified=false`。

## 当前发布阻断项

完整production profile、最终只读`report`、双槽加速state、所有业务持久边界kill矩阵、真实near-full/ENOSPC、原生x86-64与
ARM64长时运行、独占物理HDD/NVMe介质以及真实24小时/7天/30天证据尚未关闭。详见
[根长稳Worker验证记录](SOAK_PRODUCT_WORKER_VERIFICATION.md)和
[长稳认证控制面验证记录](SOAK_CERTIFICATION_VERIFICATION.md)。
