# Retention公共读取基础验证

- 日期：2026-10-09
- 先行设计：ADR-0428 / 760eaf31
- 实际实现与受测源码：00ee277d
- 状态：读取原语专项通过；公共HTTP/SDK/MCP控制面尚未交付

## 实现与未缩减的目标

生命周期enum和紧凑generation metadata下沉retention-api，Catalog原路径
保留re-export及字段规范顺序。Catalog新增无配置复制的metadata和单锁
read_status；没有文件路径/内容摘要输出、隐式catch-up或payload hash。
可传输continuation使用固定逻辑DTO、每Catalog进程内epoch/key和规范字段
BLAKE3 keyed MAC；resume恢复原私有游标，仍走原page的身份、revision、
filter、检查/输出/编码字节/父内存/期限边界。没有替换原分页和reclamation
cursor，也没有持久化MAC key、修改WAL格式或增加存储版本兼容分支。

MAC比较使用BLAKE3 1.8.5 Hash的常时相等，已核对固定本地依赖实现；不是
比较原始数组。Signer只占固定48B且Debug脱敏。随机初始化沿用项目UUID
熵源，固定密钥规范字段测试用于对拍，不输出生产key。MAC保护分页语义，
不是认证、租户权限或文件健康证明，不能代替公开端点的鉴权及scrub。

## 实际执行链

证据根为本分支`target/verification/adr-0428.read-foundation.7NVcOWT0`。
真实handle7049从01:34:11至01:36:37 UTC终态0（2026-10-09）。冻结HEAD、
全部tracked/untracked输入和runner，终态后摘要复核通过，随后才写本报告。
保留stages.log、实际命令、完整stdout/stderr、Cargo JSON、test inventory、
实际程序SHA以及gzip归档；归档解压SHA与受测程序匹配，不重复保留大型
未压缩Engine副本。实际执行的是Cargo JSON绑定的成功lib/test executable，
没有猜测program路径或将编译当作测试。

| 实际阶段 | 结果 | 测试执行wall |
|---|---|---|
| logical-new | 新2通过：生命周期/metadata规范JSON及u64极值，固定DTO/512B/未知字段及数组长度 | 0.00秒日志精度 |
| catalog-new | 新9通过：序列化续页、字段/MAC篡改、其他/重建目录、move和失效、空筛选推进、原资源边界、busy与紧凑读取、最大generation | 0.00秒日志精度 |
| mac-new | 新1通过：全部state的固定域分离/BE字段独立oracle、48B及key脱敏 | 0.00秒日志精度 |
| engine-new | 新2通过：真实WAL/Checkpoint/普通提交不失效，重启拒绝旧token；真实生命周期提交使旧token失效，元数据不泄漏config/失败细节 | 2.44秒 |
| logical-related | 原21通过，排除刚通过的新2项 | 0.00秒日志精度 |
| catalog-related | 原52通过，排除刚通过的新10项 | 0.05秒 |
| engine-catalog-related | 原11通过：恢复/备份/failed discard/reclamation原子及wire消费者，排除新2项 | 8.26秒 |
| engine-debt-related | 原10通过、1 child入口ignored | 2.23秒 |

合计14新增、94相关，共108项实际通过，1 ignored不单独算覆盖。没有重复
新增用例来增加数量。默认并发和原期限/样本不变，未执行SDK或端点用例。
篡改测试覆盖版本、16个epoch字节、revision/after各64位、filter及MAC全部
256位；非法输入不改变Catalog状态。最大64KiB config不进入紧凑元数据。
该证明不等于已经完成fuzz/安全审计、真实HTTP输入限额或TS精度接线。

三组件all-feature lib test编译55.33秒，all-target/all-feature strict17.93秒、
no-default strict15.10秒；fmt/architecture/formal通过。原ARM64 cross14.55秒
通过，但不是原生ARM64执行；API/Catalog类型下沉不新增逻辑到物理反向依赖。
没有重跑上一轮governor/WAL、全Engine/workspace、production、SDK/ABI/MCP/
多配置E2E或N。实际Engine消费者测试不是公开端点的E2E。

### 实际程序SHA-256

| 程序 | SHA-256 |
|---|---|
| retention-api | `16936d9f73e87d40b65b1a7b098354e11a752e132005aa54ebaf6796883db259` |
| retention-catalog | `04461fcd6ca623e1943dfc697ff162c789b8ffc7a6ef3ae723e220785d9762bc` |
| Engine | `5007d52e8978fa0d8d9178712c6646b8a314e6b1c7daa0efab66145a6e3ff2c0` |

`artifacts.sha256`、`archives.sha256`和各`*-restored.sha256`保存实际路径及
归档映射。反向消费者曾有失败的旧完整链仍保留，不移记本轮较小范围通过。

## 环境、边界与下一步

Rust1.98.1、GCC`/usr/local/gcc-14.2.0`、原musl builder/cross脚本、jobs2与
incremental0；TMPDIR在持久ext4。8GiB容量守护不变，实际最低可用
10,741,563,392 bytes；期间容量有外部波动，不记作本轮主动回收收益。
设备是Virtual Disk，不冒充HDD性能。新生产文件54/123行，新测试最大309行；
Engine未变仍1477行。主线用户.gitignore未修改，原SHA仍为
`0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e`。

这一步关闭可传输游标和紧凑Catalog读取前置，不是完整公共读取控制面。
HTTP必须在解析前限制512B，输出wire必须持有父费用直到最后body owner，
专属权限和数据库system scope必须在读/解析之前验证；这些接线仍待实现。
随后贯通Rust/Python sync+async/TypeScript/MCP，并执行实际公开调用E2E。
历史常驻父预算、Ready恢复、完整生命周期写操作、取消后的持久回收计量、
原1ms/Retired间歇性失败、新组合L3及全部N仍开放。未合入主线，
execution_ready=false；原始完整生产目标不变。
