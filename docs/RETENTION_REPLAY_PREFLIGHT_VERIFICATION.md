# Retention源回放无副作用预检验证

- 日期2026-10-09；先行设计/真实反例53caa14a，实施及受测源码bd41c29d
- 状态：本优化专项L1/L2/strict/static/原cross通过；全产品execution_ready=false
- 分支feat/retention-runtime-spi，未合主线/未发布；原生产目标不变

## 确定问题与实现

源账本在profile后为0，旧Prepared构建仍创建/同步工作区，直到真正源scan才
拒绝。给原真实Engine用例增加前后I/O receipt严格相等断言，原10秒期限、
原并发/预算/工厂/数据和原正常路径全部保留；不是替换为轻量mock或忽略测试。

common新增ensure_candidates，与ensure_io相同只读检查；不改变consume行为。
逻辑source SPI新增可选preflight_replay，缺省只检查期限。Engine source对原
账本预检至少1个候选（governed空扫描也有source dispatch），不假设输出
行数/完整扫描成本、不收费或预留。Prepared在冻结身份与原内存探测之后、
算法operation及workspace之前调用；真实scan的全physical输入收费仍保留。

正常成功没有新分配、Engine锁、registry或持久格式；错误沿用有界StableError。
exact-seed恢复receipt、FullArtifact验证、所有必要sync和WAL边界保持原样。
预检不是健康证明或工作lease：正数预算通过后仍可在原scan正确拒绝。
细节与影响分析见[ADR-0439](adr/0439-retention-source-replay-preflight.md)。

## 实际终态及反例

各证据根在本分支target/verification；HEAD/源码/runner冻结，保留实际命令、
Cargo JSON/inventory/程序SHA/归档、stdout/stderr及终态，未运行中修改候选。

| 候选 / 证据根 | handle / UTC终态 | 结果 |
|---|---|---|
| 53caa14a / adr-0439.baseline.WUzopCyZ | 45762 / 12:55:05 exit101 | 编译成功；实际耗尽预算后的publish仍增加I/O，零副作用断言失败 |
| bd41c29d / adr-0439.iteration.aNGA908S | 70656 / 12:58:48 exit0 | 原反例及5新增具名测试通过 |
| 同bd41c29d / adr-0439.l2.wJ8cwtVY | 28906 / 13:04:15 exit0 | 原默认并发及全部所选L2、strict/static/原cross通过 |

同一真实路径的exhausted-publish前后差值：

| 项目 | 旧路径 | 新路径 |
|---|---:|---:|
| metadata operations | 41 | 0 |
| admitted/completed data bytes | 136 | 0 |
| completed read/write bytes | 68 / 68 | 0 / 0 |
| data operations | 2 | 0 |

新路径严格比较整个receipt相等，不只检查最终文件不存在；源与verification
账本余量也不重置。旧样本exhausted-profile累计3.116ms、exhausted-publish
126.275ms；新L1为4.538/4.560ms。wall仅诊断、不是配对性能/CPU/P99认证，
不计算或宣称通用加速比，确定效果为这类拒绝请求不再产生额外工作区I/O。

## 去重覆盖与调度

新增5项：common精确/超额/0/usize最大值/期限且不扣费；SPI缺省不扫描；
实际resident/checkpointed source成功及拒绝无I/O/不扣费、通过后原scan仍会
拒绝；真实工厂prepare后可选provider预检Error/panic无publish/open/二次源
扫描且退款；预检成功仍真实四表回放、发布、final-open和FullArtifact。

原Engine大用例的零I/O反例已加强，归为相关用例，不另算新增。L1先执行6项
（5新增+1加强）；L2按风险补原默认并发，需在该组合中再次运行加强用例，
去重不相加。其他已L1覆盖项明确skip，不重编Engine来更换过滤器。

| L2范围 | 成功数 | 程序wall秒 |
|---|---:|---:|
| 原build生命周期/准入 | 16 | 4.60 |
| Engine runtime原默认并发，含原10秒用例 | 29 | 7.56 |
| Engine projection其余 | 12 | 1.62 |
| 原Ready WAL / 进程 / prepare后期限 | 各1 | 25.34 / 47.50 / 16.24 |
| common其余 / retention-api其余 | 80 / 23 | 11.83 / 0.00 |
| runtime组件 / Paged factory其余 / source profile | 16 / 26 / 4 | 0.00 / 17.37 / 0.00 |

共209相关、加5新增=214不同用例成功；矩阵parent含20个WAL Error/Panic、
33个Exit/TERM/KILL和3个精准prepare后过期场景，保持原样本，不另算56个测试。
common 3个ignored CPU基准未执行、不计成功；其他未执行helper/bench同理。
Paged原缺省provider、空代、冻结身份、错误/恢复/未知seed和真实文件消费者
继续通过；原生Ready16及20/33/3证明新增源预检未削减原恢复/提交边界。

未重跑不受影响的HTTP/SDK/MCP、Catalog/Storage/WAL组件全量、完整workspace
测试/production或无关N。公共SPI与预算影响已用直接消费者及原跨架构编译
覆盖；最后仍须独立完整生命周期组合L3/N，不把Cargo依赖编译当作消费者测试。

## 历史并发失败的边界

原0438 runtime 28通过/1失败及所有日志保留。已证明一项确定浪费的物理工作，
并在当前候选原默认并发取得29项全过；其真实exhausted-publish累计4.316ms，
publish-open累计1.811s，剩余约8.189s。不能从一次新候选通过推断共享设备
尾延迟或所有历史1ms/Retired间歇根因已消失。只关闭零I/O反例，不回写旧失败，
不通过延长期限、串行化、缩小样本或挑绿重复来声明可集成/可发布。

## 程序、成本与环境

| Cargo JSON绑定实际程序 | SHA-256 |
|---|---|
| Engine | df7669cddbe3455178fb5c6adc18cbbd07e3be4f861edd6ee5f46531fe04d2c0 |
| common | c5fe9a19b5a67739d411a60cf9f1f83ca2261e30c152fb2c005490f8be811e2e |
| retention-api | 93ee281eee24eb83c3cc5e7e1c98137d29d741179ae1dc4a62e26916b9bb7f03 |
| retention-runtime | 3caa3a13cdefaa7aca61132ec23d9df978075c76ea0b03a96e4c2f62e112ab15 |
| retention-paged | a3ffa7a49ae3903a27d7e1a31327e76d08f1b57d993e5fc76ae0712dd4a6673e |

反例编译Cargo32.52/guard33.045s；正向公共依赖变更重编Cargo56.84/guard57.047s，
与测试wall分开。四组件strict4.041s、root all/default strict19.039/13.040s、
原cross33.045s；L2复用正向Engine，不再从全链重建。所有候选仅一轮必需反例/
正向/模块验收，保留失败而不是反复测试取绿。

Rust1.98.1(48a229ceaefd4985c50990b14116b6d856af0985)/LLVM22.1.8，GCC
/usr/local/gcc-14.2.0、原/base-devp/rust-builder-linux-musl-14.2.0脚本；jobs2/
incremental0/8GiB保护和持久TMPDIR。ext4/dev/sdd1为共享Virtual Disk，不是
物理HDD；cross不是ARM64原生。未清盘/删除产物/上云。main用户.gitignore
SHA仍0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

## 后续

下一功能为HTTP构建的鉴权/有界阻塞执行/原期限与失败物理进展，再贯通五SDK/
MCP及activate/rollback/catch-up/reclaim/scrub。HTTP build本轮仍未开放。
成功路径CPU成本、完整组合L3/production、长稳预检、原间歇根因、双原生/互换、
物理HDD、30对/RSS/P99、断电/安全/fuzz/长稳等硬门禁继续开放，完整目标不缩小。
