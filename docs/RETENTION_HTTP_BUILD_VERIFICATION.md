# Retention HTTP构建专项验证

- 日期2026-10-09；先行设计/真实反例0c1f298e，实施09640670
- 夹具修正76a8a929，最终受测ec0bb1b9190305452fa5afca75382bbcfa7adf11
- 本功能L1/L2/strict/static/原cross通过，完整产品execution_ready=false
- 分支feat/retention-runtime-spi；未合主线/未发布；没有缩减原始生产目标

## 实现与真实反例

[ADR-0440](adr/0440-retention-http-build.md)先冻结模块、所有权、错误进展和
验证范围。真实Database经Router登记Building成功后，旧build路由实际404，
原200断言失败；不是mock/故意非法请求。新路由鉴权先于输入，复用严格
读体/key/query/deadline工具，spawn_blocking直接调用原生协调器，不复制算法。

读体费用与8192B dispatch费来自同control子池，并移入排队/运行闭包；断连
不释放后台费用，队列总量有限。原共享单permit/WAL/预算和所有必要sync不变。
原生Error/Receipt持有到进展编码完成；失败使用固定2048B临时/4096B输出，
预付owner保留至最后Bytes，不再申请父池。纯数字version1 DTO没有物理依赖，
未知版本拒绝；错误脱敏但独立物理进展不丢失。原API错误逻辑拆模块，公开
路径/旧映射保持不变，api.rs由2974降到2887行。

## 冻结运行与全部终态

证据根均在本分支target/verification；每轮冻结HEAD/所有tracked源码和runner，
记录Cargo JSON实际程序、inventory、SHA及归档、命令/stdout/stderr/终态。
运行中没有修改候选、runner、期限/预算/原并发或样本；按handle观察，不因
等待超时重启。未清盘/删除产物/上云；main用户.gitignore原SHA保持不变。

| 候选 / 证据根后缀 | handle / UTC终态 | 实际结果 |
|---|---|---|
| 0c1f298e / adr-0440.baseline.27u6JUyI | 49065 / 13:22:13 exit101 | 编译成功；真实登记后build旧路由404，原200断言失败 |
| 09640670 / adr-0440.iteration.oDFmrFup | 66675 / 13:31:31 exit101 | 夹具直接比较不支持PartialEq的FaultAction，编译失败，未运行测试 |
| 76a8a929 / adr-0440.iteration.SNIvfA17 | 19315 / 13:33:19 exit0 | 改为matches!；8条HTTP行为及2条诊断边界成功 |
| ec0bb1b9 / adr-0440.l2.n8vyFHdz | 47942 / 13:36:52 exit101 | 所选模块/DTO全部成功、daemon构建成功；本地bind被沙箱EPERM拒绝，进程E2E未进入业务 |
| 同ec0bb1b9 / adr-0440.continue.ACxQep8L | 77631 / 13:42:50 exit0 | 授权本地监听后复用原程序补实际daemon，另补3个错误直接消费者及未执行strict/static/原cross全部成功 |

沙箱失败没有覆盖/删除，续跑先核对同HEAD/源码与原程序SHA，不重编或重复
已经通过的模块。进程夹具审计期望在第一次执行前核对为原生产action
retention.generation.build（event才为ready），不改实际审计逻辑。

## 去重覆盖

| 最终候选范围 | 通过 | 实际测试wall秒 |
|---|---:|---:|
| Retention HTTP read/register/fail/build及诊断 | 24 | 9.15 |
| 原API授权/协议/query失败等错误消费者 | 27 | 2.24 |
| 原生build生命周期/准入 | 16 | 5.14 |
| 原生control读取/登记/失败及恢复 | 19 | 3.18 |
| 纯control DTO | 11 | 0.00 |
| replication错误直接消费者 | 3 | 1.25 |
| 真实daemon构建/审计/TERM重启 | 1 | 1.20 |

合计101个不同用例成功：12新增、89相关。L1的10项已包含在最终HTTP24项中，
不重复相加；队列abort两个分支和HTTP WAL Error/Panic为具名测试内部场景，
不另凑测试数。普通HTTP选择6项ignored，其中本次build daemon单独实际执行，
其余5个旧读取/SDK进程E2E没有重跑，不计成功。不是全workspace或production。

新增覆盖：真实公开登记→Ready/精确重放；真实system/所有拒绝角色/显式manage
且不授read/deny/实际subject；严格body/key/content-type/query/服务端cap及key
可重试；缺失/终止态/语义漂移和Failed后原Ready；实际metadata限额失败的进展
与最后wire费用；当前线程执行器中的真实Storage prepare暂停仍可liveness，
abort HTTP future仍持费，释放后唯一Ready；实际单blocking thread队列过期
408、完整device snapshot严格不变、父池满先503、abort排队任务仍持费并最终
释放；真实AppendBegin Error/Panic的fence及重开同key；满父池下全部u64最大
计数/128B code、脱敏/无效code边界；纯DTO未知/重复/负数/溢出/版本；实际daemon
完整FullArtifact metadata、审计subject/action、Failed后重放及TERM重启head4。

旧原生20 WAL/33进程/3精准期限矩阵实现未变，仍由0438/0439证据支持；本次
没有重跑或把它们算作新增网络矩阵。后续完整生命周期集成仍须组合L3/N。

## 程序、成本与环境

| Cargo JSON绑定实际程序 | SHA-256 |
|---|---|
| Engine lib test | de41e767d47930877aab0a364fd73c4c821d0e99d4abb006f2d8e7a6010f9a51 |
| control-api lib test | fb3f3d2cdb1ddac29340d2094b70c8e628dc70c63ea601b97b72b89316d89129 |
| cogniviumd dev/all-features | 84ebc2bb7d90cfe116a0c6c624759efd9ccac4abeded2222ecba13e72a63c939 |

编译与执行分开：反例Cargo67秒/guard69.186秒；L1修复编译34.79/35.040秒；
最终Engine编译34.98/36.043秒，DTO4.63/5.037秒，daemon31.20/32.049秒。
strict组件1.79/2.036秒、root all27.57/28.041秒、default18.82/19.037秒；
原cross18.78/19.038秒。行为wall见上表，不把capacity guard采样/审批等待计入
测试程序wall，不将这轮普通功能测量称为30对/P99性能认证。按L1收敛再L2一次，
保留失败并只补必要阶段，没有重启全workspace/production/全SDK链。
验收后只更新说明/README/追踪及报告，diff和正式文档L0通过；生产源码未变，
三实际程序SHA终态复核一致，不因报告更新再次重跑101项或重编产品。

Rust1.98.1(48a229ceaefd4985c50990b14116b6d856af0985)/LLVM22.1.8、GCC
/usr/local/gcc-14.2.0、原/base-devp/rust-builder-linux-musl-14.2.0脚本；jobs2/
incremental0/8GiB容量保护和持久TMPDIR。共享ext4/dev/sdd1 Virtual Disk不当
物理HDD，cross不当ARM64原生；没有新默认算法/codec/SIMD/I/O策略。

## 后续硬门禁

五SDK/MCP易用管理写、activate/rollback/catch-up/reclaim/scrub继续实施。
原间歇根因和长稳窗口预检、稳定组合L3/production、双原生/格式互换、真实
HDD、30对/RSS/P99、断电/安全/fuzz/长稳仍开放，不以本专项替代生产认证。
