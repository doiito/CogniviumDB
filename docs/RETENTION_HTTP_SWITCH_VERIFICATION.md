# Retention HTTP 激活/回滚专项验证

- 日期：2026-10-10；设计ddbef03c / [ADR-0448](adr/0448-retention-http-activation-rollback.md)
- 最终受测源码：1576702264d7480cca860b508db684c11c8a5c13
- 状态：本单元L1/L2通过；未合主线、未发布，`execution_ready=false`

## 实现与范围

新增两条POST activate/rollback，复用原生协调器和ADR-0447工作owner。
generation仅来自Path，body强制显式expected_active（null或精确u64）并允许
原有limits；system RetentionManage先于畸形输入提取。原CAS/幂等键、配置上限、
30秒缺省及包含读体/排队的绝对期限不变，不自动重试。收据不是当前active或
磁盘健康证明；跨Retired和TERM重启仍重放原commit/trace。

共通有限failure内核保留build原物理progress合同；switch错误details为空对象，
不伪造原生未返回的ledger；panic/JoinError为503 RecoveryRequired。原input及
8192字节工作项随真实worker存活，caller abort不提前退款；最后Bytes释放才退
相应费用。Engine/WAL/Storage/排序/持久格式未改。五SDK/MCP切换尚未接线。

## 冻结候选与实际执行

证据位于功能工作树`target/verification/`；每轮保存源码清单、命令、runner
SHA、stdout/stderr、实际程序SHA及归档。确认handle终态后才编辑；不因观察
中断重启第二轮，旧失败保留。

| 目录 / 源码 | 终态及执行 |
|---|---|
| `adr-0448.counterexample.8Jtj8bWt` / e806f851 | 73090，04:30:49 UTC exit101；旧路由404而非授权403，0通过/1预期反例失败 |
| `adr-0448.l1.JOLBOVp4` / 15767022 | 61267，04:47:02 UTC exit0；DTO17、默认并发API45通过/0失败/11忽略；新精确子集、strict/static通过 |
| `adr-0448.l2.IQY913tr` / 同15767022 | 58506，06:43:40 UTC持久终态exit0；原生消费者5、实际daemon E2E4、schema/default/原cross通过 |

58506观察handle之后已回收；stages.log完整记录全部阶段exit0及终态，不把
Unknown process当成功。L2实际06:42:20 UTC开始，等待授权间隔不计测试成本。
该候选没有反例之后的实现失败或重跑挑绿。

`adr-0448.l2.IQY913tr/summarize.sh`实际执行：**71不同用例通过，16新/55相关**
＝DTO17 + API45 + 原生5 + daemon4。精确子集不重复加；11 ignored不计，仅四项
显式执行E2E计入。新16为body3、failure3、switch API9及switch进程1。
严格YAML重复键/93内部引用/显式CAS/默认值/schema检查不加Rust用例数。

新行为覆盖两代Ready→Active、Retired rollback、实际subject/audit、身份/limits
漂移、旧收据、精确u64、权限/tenant/畸形输入、CAS/状态拒绝零I/O零提交且键
仍可用；响应上限/脱敏/fallback/最后Bytes持费；current-thread真实Storage暂停
时health响应、commit竞争拒绝及abort唯一提交；真实blocking queue饱和、原1ms
绝对期限、有限准入与abort持费；延迟body消耗原期限。真实HTTP WAL Error/Panic
执行activate/rollback四个嵌套场景，实际触发、fence、费用归零、关闭重开及原键
恢复；不是四个独立case，不替代原20场景WAL矩阵。

真实daemon新switch及旧write/build/read全通过：新E2E验证两代、bad CAS同键
仍可用、manage-only身份及拒绝、commit4/7/8审计、当前runtime、TERM重启后三份
原收据及离线verify。原5秒客户端期限不变。四项执行wall分别为1.16/0.49/
4.15/0.47秒，不是性能采样或P99。

## 身份、复用与成本

实际程序SHA-256（归档独立解压比对，不仅校验gzip本身）：

```text
Engine 20a06085ed99766a486f8f99c55442268908211da630c5a387628e873093469d
daemon 3f7293dc9d8ebff7a880bd1cfa09e945cfeb58521a76fe281805abb4c36253a4
DTO    94e7d0df39c2c485feb85fe33b4d9528f24e5ae29f0dc61acd34509de9e178e0
```

native-reuse.diff及独立复核证明相对e0b57f68，src/engine、retention-paged、
external-sort及Cargo/lockfile未变。0446的99真实进程/60嵌套WAL保持历史源码
证据，未重跑、不计本轮71。受影响strict/default/static及原ARM64 cross另执行。

Rust1.98.1、GCC `/usr/local/gcc-14.2.0`、原
`/base-devp/rust-builder-linux-musl-14.2.0` cross脚本；jobs2/incremental0、
8GiB保护、持久ext4 TMPDIR未变。共享`/dev/sdd1`是Virtual Disk，不是物理HDD
认证；cross不是原生ARM64执行。未清盘/上云，main用户.gitignore SHA仍为
`0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e`。

最终Engine/DTO/daemon编译36.31/1.00/32.41秒，guard wall37.043/2.037/33.046秒；
root strict13.20秒、default6.69秒、cross17.09秒，guard wall14.038/7.037/18.040秒。
API45执行9.16秒，编译与测试分计。一次旧反例、一次稳定实现L1/L2组合；没有
完整workspace/production/全SDK重跑。

## 剩余与后续

先独立设计Rust SDK/MCP切换helper，再接其他语言；独立公开catch-up/scrub/
reclaim、长稳窗口预检/历史慢尾、新稳定批次L3/production及30对性能/RSS/P99、
物理HDD、原生双架构/互换、安全/fuzz/长稳仍开放。当前HTTP单次成功不关闭
历史共享盘慢同步/超时根因，不允许据此合主线或宣称全产品生产级完成。
