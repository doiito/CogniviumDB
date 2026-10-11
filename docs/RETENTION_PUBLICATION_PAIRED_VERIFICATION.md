# Retention发布策略真实配对测量

- 日期：2026-10-11；测量工具已交付，数值门槛未通过，默认仍Immediate
- 先行设计123853e5：[ADR-0478](adr/0478-retention-publication-paired-measurement.md)
- 受测Rust实现f71ed3ef001777ef5befedbcc17446003c056606
- 前置策略及故障证据：[B2记录](RETENTION_PUBLICATION_POLICY_VERIFICATION.md)

## 实现与范围

共通testkit新增有界Linux ProcessMemory观测：明确VmRSS/VmHWM单位，拒绝
缺失、重复、溢出及不一致数据，不用内存reservation冒充RSS。Engine测量
按fixture/actor/series拆分，所有文件≤3000行，只通过cfg(test)接入。
离线工具有界读取JSONL并拒绝重复字段、截断、失败、PID/顺序/输入/配置/
输出/账本漂移、样本不足与虚假summary；复算分位和固定2000次配对bootstrap。

每类同一已关闭checkpoint Building输入复制到各臂新目录，复制文件及
目录逐项sync在计时外完成。每臂独立新进程，以公开Engine API计时原
source捕获、prepare、四表发布、final-open和唯一Ready/WAL。打开、输入
复制及最终验证不计入build wall，copy wall另记。全程不drop_caches/
全局sync，不用/tmp/tmpfs；不声称冷缓存。三类输入分别为空四表（仍有
非零head）、8组真实关系、32组关系；外排两臂均maximum_records_per_run=2，
强制16个初始run/表，但这不是超内存规模认证。

Immediate对Batched(4)，参与数包含调用线程；每类30对、AB/BA交替，
共180个不同PID，全部保留。原产品30秒期限不变；120秒仅为独立child工具
守护上限。逐臂保留完整日志、原I/O收据及内存/配置见证；pair核对同输入、
同Ready/Manifest/八文件、同账本；独立查询复核0/8/32组due及Chunk/Claim
关系、FullArtifact、同key重放和Database verify。无自动重试或异常值裁剪。

## 实际正式结果

实际Cargo JSON证明普通production lib-test：opt3/debug_assertions=false/
overflow_checks=true，features为`["default"]`，Cargo.toml的default组为空。
非all-features性能程序，不带fault-injection等诊断开关。环境为本机
x86-64、Rust1.98.1、GCC14.2.0、WSL2、持久ext4 `/dev/sdd1`；实际叶设备
model=Virtual Disk，host_exclusive=false，未采硬件计数器。ROTA=1不能
证明物理HDD，不是独占主机、冷盘或原生ARM64认证。

下表wall单位ms；区间是配对相对变化均值的95% bootstrap区间，不是P95区间。

| 输入（各30对） | Immediate P50/P95/P99 | Batched4 P50/P95/P99 | 配对平均相对变化与95%区间 | 本case数值门槛 |
|---|---|---|---|---|
| 空四表 | 172.018 / 262.292 / 274.499 | 123.482 / 201.334 / 213.309 | -19.669%，[-32.653%，-4.772%] | 通过 |
| 8组驻留关系 | 212.324 / 312.257 / 342.926 | 144.414 / 209.731 / 290.107 | -29.151%，[-38.231%，-18.797%] | 通过 |
| 32组强制外排 | 1863.267 / 2285.955 / 2388.018 | 1821.118 / 2353.683 / 3111.849 | -0.315%，[-6.819%，5.960%] | 未通过 |

全系列180臂正确性和完整性通过，但要求所有case区间上界<0且P95不回退
的整体数值门槛未通过：外排区间跨零，P95约回退2.96%，其最大样本也更慢。
不重测挑绿、不切默认、不把统计拒绝改记为工具故障或产品构建失败。
即使数值通过，缺物理HDD/双原生/规模/尾延迟等也必须default_eligible=false。

子进程整个生命周期HWM（含打开）范围MiB如下，不是build独占RSS增量：

| 输入 | Immediate | Batched4 |
|---|---|---|
| 空四表 | 23.297～24.809 | 23.543～24.938 |
| 驻留关系 | 23.922～25.430 | 24.242～25.664 |
| 强制外排 | 24.855～26.430 | 25.285～26.648 |

本次控制请求父池原limit=1,048,576字节，两臂账本均在原帽内，成功释放。
各case实际完成数据字节128882/380344/1223612，获批各多1字节为合法EOF
预准入；metadata操作103/103/1555，两臂相同。更多外排metadata是下一步
阶段归因的线索，不能直接断言全部耗时来自fsync，也不授权删除耐久屏障。
本报告不覆盖整个Engine retained-memory/RSS上界。

## 验证调度、失败及终态

相关软件合同去重：testkit benchmark模块18（3新/15相关）、新Engine精确
合同2、最终Python工具模块10，共30；真实测量合同显式执行成功1，合计31
不同（16新/15相关）。180内部actor不另加到测试数量；smoke和正式属于同一
测量入口，不重复加数。普通inventory两ignored为受控child和显式测量入口，
后者已正式执行；单独child入口不算独立验收通过。

最终Rust源码的strict、default、原ARM cross及architecture/formal-docs/fmt
通过。生产算法源差异为空，复用0477已归档runtime/paged/Engine及两新旧
故障矩阵，不重跑完整Retention/112秒Local清理、全SDK/26E2E或workspace。
最终工具只增加artifact predicate，新增反例及原系列离线重放，不重跑计时。

证据在worktree `target/verification`，UTC终态和失败均保留：

- adr-0478-l1，handle61384，06:41:12 exit0：初版精确合同/六臂smoke通过。
- adr-0478-l1-final，handle58597，06:44:29 exit101：Clippy要求is_multiple_of；
  尚未执行后续阶段，仅等价写法修正，不改变顺序或产品帽。
- adr-0478-l1-final-fixed，handle4591，06:46:22 exit0：最终Rust strict、
  精确2/工具当时9及六臂smoke/完整性通过。
- adr-0478-l2-formal，handle35859，06:57:18 exit1：18模块、default、原cross/
  static及production编译均通过；启动前工具误把空default组当空Cargo列表，
  所以未启动正式样本。保留原runner，只修新续跑工具，复用同一程序/回归。
- adr-0478-formal-resume，handle35877，07:01:36 exit2：完整180臂、原始完整性/
  归档postflight通过；2表示完整有效测量的数值拒绝，非缺样本或进程失败。
- adr-0478-final，handle79376，07:06:49 exit0：冻结df5b574a的最终工具10项、
  同一原系列离线重放仍为数值拒绝2、postflight及L0门禁通过。Rust/生产
  source与受测f71ed3ef完全相同，不重跑计时/编译或已通过回归。

构建与执行单列：production编译实际5m03s（guard304.093s）；正式series
172.064s（含复制、子进程启动/open/验证/报告，不是被测build时间之和）。
testkit harness2.89s；strict/default/cross guard12.041/13.038/28.041s；
两次smoke仅作工具验证，不作收益证据。不据此推算全开发测试时间占比。

## 复核及剩余门禁

[精简机器证据](evidence/retention-publication-paired-0478.json)保留全部180个
wall样本、180个HWM和重算统计，不冒充完整原始收据。完整185帧JSONL、
逐actor目录/stdout/stderr、source/runner SHA、Cargo JSON及实际程序gzip
仍在上述formal-resume和l2-formal目录。

- 实际程序SHA256：c302ab788c5b22b874c099b6d280e1254597bc7e17d60ef0dd1f31dbd1257dc9
- 原始JSONL SHA256：5534bb013a770061bc23f3b0464b3a68e7fe32bcc0464a549ba26a87156a5a40
- 原postflight SHA256：840322d1fa077a7f7ea297f99a862c23ce04def5265818bd2fb9aebf9aa435d5
- 最终工具postflight SHA256：33e841deadb5266903e73008197853f0f5c7c6fed1879197288fa85650e22224

离线复核命令为`python3 -B scripts/lib/retention_pair_acceptance.py <series.jsonl>
--cargo-json <production-build.stdout> --executable <实际Cargo程序>`；退出0表示
完整且数值通过，2表示完整但数值拒绝，1表示证据/工具错误。正式重现须
使用冻结干净提交、实际artifact audit及持久独立新目录，设置
COGNIVIUM_RETENTION_PAIR_MODE=formal、COGNIVIUM_RETENTION_PAIR_ROOT和
COGNIVIUM_RETENTION_PAIR_REPORT，再对实际lib-test程序显式执行
engine::retention_control::build::tests::paired_perf::actual_engine_publication_paired_measurement
--exact --ignored --nocapture；不能把smoke、仅编译或CPU微基准当30对。

后续先归因外排准备/同步/最终打开等阶段，再设计有界可复用优化；同步
参与数1/8敏感性、混合并发尾延迟及目标介质认证仍开放。旧三项期限失败/
历史慢尾、全L3/N、双原生/互换、真实模型、安全/fuzz及长稳不由本单元关闭。
原工具链/jobs2/incremental0/持久TMPDIR/8GiB保护保持；未专门清盘、上云、
合主线/发布或改用户main .gitignore，execution_ready=false，完整目标不缩减。
