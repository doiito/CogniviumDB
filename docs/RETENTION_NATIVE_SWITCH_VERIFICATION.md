# Retention原生切换与前缀证明验证

- 日期：2026-10-10；状态：原生专项通过，较大默认并发L2失败未关闭
- 最终受测生产源码：`c74422f5`；后续纯报告提交不改变该程序身份
- 分支：`feat/retention-runtime-spi`；未合主线、未发布，`execution_ready=false`
- 设计：[ADR-0445](adr/0445-verified-prefix-and-native-retention-switch.md)
- 用法及边界：[原生生命周期](RETENTION_NATIVE_LIFECYCLE.md)

## 范围及实现顺序

承接e965a4f4，ba30811b先设计，88d71bce实现原生activate/rollback与线性前缀
证明。602aedf1修复临时scope借用夹具；76ac0a83补故障/期限并修正实际mutation
计数。a663cebd先细化不透明安装证书、锁外旧实例析构与66进程场景，9132cebd
加固；c74422f5使预提交catch-up报告也绑定实际切换记录的新source digest。

control DTO、switch准入/提交、candidate、prefix、Integration participant各自
成模块；不新建持久格式或WAL变体。只有成功冷验证能产生实例/父预算/不可变
身份/head/coverage/lineage/期限绑定的线性证明。same-head不访问authority；
suffix只点查新增耐久记录，不扫描旧overlay。候选直接处理唯一的实际
DurableRecord，不复制audit/outbox构造。WAL后对拍实际coverage才生成私有安装
证书；错误/unwind fence。旧runtime所有权移到外层session，在提交guard释放
后析构，旧读lease不变。新模块纳入原架构门禁，源文件均未超过3000行。

HTTP/SDK/MCP没有新增切换接口；现有管理HTTP回归仅证明旧消费者兼容。
独立公开catch-up/scrub/reclaim仍未交付。内部优化不是磁盘健康证书。

## 环境与取证

本机Rust1.98.1、GCC `/usr/local/gcc-14.2.0`、jobs2、incremental关闭、8GiB
容量保护，TMPDIR/data在持久ext4 `/dev/sdd1`。该设备是共享Virtual Disk，
不是物理HDD认证环境。未专门清盘、未上云、未改主工作树用户.gitignore。
交叉检查沿用 `/base-devp/rust-builder-linux-musl-14.2.0` 与原脚本，不能代替
ARM64原生执行。各目录位于本功能工作树`target/verification/`，保留runner
及SHA、源码/输入、实际命令、stdout/stderr、编译/执行耗时和程序归档。

| 证据目录/源码 | 真实终态及结果 |
|---|---|
| `adr-0445.l1.ZwTU0P4n` / 88d71bce | handle26917，exit101：DTO3通过；Engine E0716夹具编译失败，Engine未执行 |
| `adr-0445.l1-resume.piP7ODmY` / 602aedf1 | handle12203，exit101：15通过/1失败；suffix实际1条Schedule mutation，夹具误算2条，非算法漏处理 |
| `adr-0445.l1-final.LHRehS9u` / 76ac0a83 | handle1224，02:19:55 UTC exit0：原生20通过，执行194.75秒；含40 WAL与4安装错误/异常场景；不是后续加固版本全验收 |
| `adr-0445.l2.2j5XoE7J` / 9132cebd | handle92102，02:30:53 UTC exit101：ownership1、DTO14通过；较大默认并发123通过/7失败/4忽略，307.49秒 |
| `adr-0445.resume.nF92xW0t` / c74422f5 | handle53614，02:44:03 UTC exit101：原生非process22通过127.18秒，process matrix1通过229.94秒（66实际场景）；后续相关消费者通过；HTTP首次localhost bind被sandbox EPERM阻断 |
| `adr-0445.http-resume.hLFd9MlZ` / 同c74422f5 | handle48220，02:47:25 UTC exit0：获准仅续跑原HTTP两项、静态门禁和原ARM64 cross；复用同SHA程序，不重复原矩阵 |

最终root编译40.69秒（guard41.043秒），daemon编译46.16秒（guard47.089秒），
root all-target/all-feature严格检查17.54秒；原cross37.71秒（guard38.045秒）。
编译不是用例耗时，时间也不是正式性能结论。HTTP build实际用例4.29秒。

实际程序SHA-256（gzip归档已独立核验解压后的程序摘要）：

```text
9132cebd Engine  3772791614b9cd11a55813a9877c5c0a13c8a5dbb4357120cb8a3858eb7bc0c1
9132cebd DTO     3df320ba3edef00ae5a69a8a2558fba3731eca5bbdb37984ebaf620275eff9cc
c74422f5 Engine  c893f1440904a67aa1a28b6e5e01d32594507c46352c78752d1adb96c6ada2de
c74422f5 daemon  a3a2333acaa0171cf00eb26a0e9276930fd5f2359fe201e741bdc43989925365
```

## 通过证据、去重与复用

`http-resume/summarize.sh`已实际校验唯一case清单：**193不同用例通过，26新/
167相关**。新原生23（非process22 + process matrix1），DTO3。66真实
Exit/TERM/KILL和40 WAL Error/Panic是嵌套场景，不另外累加为不同case。
每次process rendezvous均确认目标边界后中断、重开、恢复原key并对拍唯一提交。

最终实际root74项包括原生23、回收15、reaper3、index消费者7、资源1、core
backup1、API unit22、真实daemon旧HTTP2。report精确测试已包含在22内，重复
执行只计一次。回收15明确没有执行旧process matrix，不称其完整N门禁通过。

另复用9132cebd较大组合内105个未变旧root正例和DTO14。`source-reuse.diff`
记录9132cebd→c74422f5：生产变化仅新增prefix digest getter与候选prepare
报告绑定该digest；既有冷验证/open、共通Integration及旧消费者未改变，
DTO crate完全未变。新路径23项均在最终程序实际执行。原旧程序、源码、命令
与case清单保留；这种覆盖复用**不构成新的完整L2组合通过**。

通过的反例还覆盖外来实例/预算/身份、回退head、lineage漂移、失败后证明
失效、CAS/幂等漂移、显式null/full-u64 wire、tail硬上限、准入/锁忙、资源
退出、实际Storage prepare到期、旧读lease及提交锁外最终析构。HTTP两项是
现有register/fail/build的实际daemon权限/审计/TERM原收据回归，不是新switch
HTTP API。fmt、架构、正式文档、DTO strict、root default及原cross通过。

## 较大默认并发失败：未关闭

以下7项原ID均位于root `engine::`下，原日志保留，不能以隔离通过冲销：

```text
retention_control::build::tests::deadline::real_register_fail_and_ready_expiry_after_storage_prepare_is_before_wal_and_retryable
retention_control::build::tests::faults::actual_ready_wal_all_append_error_and_unwind_points_recover_same_key
retention_control::build::tests::process::native_ready_all_append_and_final_open_exit_term_kill_recover_exact_generation_and_key
retention_control::switch::tests::faults::native_activation_wal_error_and_unwind_matrix_fences_and_recovers_original_key
retention_control::switch::tests::faults::native_rollback_wal_error_and_unwind_matrix_preserves_durable_truth_and_replays
retention_control::switch::tests::process::native_activate_and_rollback_all_append_and_candidate_exit_term_kill_recover_exactly_once
retention_runtime::tests::persistent_artifact_is_scrubbed_caught_up_installed_and_reused_without_second_open
```

runtime用例在新prefix之前的publish-open耗时10.3745秒，超过原10秒，报
`IO_OPERATION_DEADLINE`；相同边界曾有历史失败，但不能据此认定同一根因。
旧build到期marker等候30秒Timeout，Ready WAL未到目标fault，Ready子进程
等候超时；新rollback/process在公开build夹具报`IO_OPERATION_DEADLINE`/
`EXTERNAL_SORT_IO`，并非所有目标fault已经验证。新process原组合只到16/66，
不计matrix通过；最终专项66/66也不关闭原组合。activation WAL组合也在后续
公开build夹具报`IO_OPERATION_DEADLINE`，不是全部目标fault均已覆盖。
4 ignored（性能/子进程入口等）不计覆盖，组合失败后的原计划阶段未执行。

未修改原deadline、资源cap、默认并发、故障场景数量。失败后宿主I/O pressure
快照仅为诊断线索，不是失败时因果证据。需要先剖析构建/排序/最终打开的
实际读写、sync、等待及并发竞争，形成设计与持久性证明后优化；不能直接
删fsync、放宽期限或串行重跑来宣称关闭。下一步先精确失败诊断/L1，修复
收敛后重新验收受影响默认并发L2，不重启无关workspace/production/全SDK。

## 性能证据与开放认证

固定输入证明：旧cold same-head仍检查2条历史，新seal same-head authority
capture为0；已验证34条前缀后新增1条，只发生4次authority capture、1条commit
及1个Schedule mutation，candidate预算2。说明消除重复前缀工作，不能宣称
零设备I/O、实测P99提升或HDD吞吐。tail64还不是独立小字节时延包络。

30对A/B、RSS/P99、物理HDD、双原生/互换、独立安全/fuzz/长稳及稳定生命周期
L3/production仍未执行或未关闭。完整原始需求及生产认证仍以
[需求追踪](REQUIREMENTS_TRACEABILITY.md)为准。

报告/调用说明/追踪更新后仅执行L0：`git diff --check`、`cargo fmt --all --check`、
`scripts/check-architecture.sh`与`scripts/check-formal-docs.sh`均终态0；没有因
纯文档更新重跑重型链。main用户.gitignore摘要仍为
`0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e`。
