# 有界只读 Retention 回收计划验证记录

日期2026-10-11（Asia/Shanghai）；[先行设计](adr/0462-bounded-readonly-retention-reclamation-plan.md)。
原生功能单元L1/L2通过；完整ADR-0387与生产认证仍开放，execution_ready=false。

## 设计、实现与边界

e21143f2先设计，8cdf1568加入外部公共surface反例，42d724e7实施。
2d06323e补探测末尾inode复核并修正分页夹具，56c915ee补首次head/revision
一致观察：实际page必须先检查所捕获revision，再分类grace，避免并发退休
导致新retired_at与旧head混用而误报损坏。最终候选56c915ee实际执行全链，
没有用旧源码成功替代本轮共通锁/物理消费者回归。

新Database::plan_retention_reclamation是瞬时advisory、非耐久、无逃逸claim的
有界观察，支持只读副本。显式选择Retired回收或Failed废弃，扫描所有遇到的
代际并返回Eligible/Busy/GracePending/IncompatibleLifecycle。执行时仍须由
原0461入口重新复核CAS/状态/grace/全部exclusive claim；计划不是预约或健康证明。

公共DTO、Engine plan/cursor/receipt/snapshot及Local probe独立模块。扫描复用
Catalog.page及新的非阻塞selected binding visitor，不复制配置/全历史；原
visitor与新visitor共通实现。输出与中间工作区支付父费用，原期限/逻辑I/O/
设备I/O/metadata及候选账本累计不补充，owner析构释放输出费用。

continuation最多既有512字节，认证首次head、可信管理身份、操作/grace策略和
目录epoch/revision。普通业务提交可续页但不推进计划head；目录变化、重启或
篡改返回冲突。末页也复核revision；没有token不代表可混用不同目录快照。

ArtifactStore::probe_reclamation是可复用SPI，未知适配器明确UNSUPPORTED且
不消耗工作，不以contains或Arc计数冒充可用性。Local复用真实inode开目录/
内核非排队exclusive锁与bound_manifest，前后检查opened/named inode，之后
释放全部锁/FD/费用。不调用写能力或quarantine，不创建文件，不scrub payload。
原GenerationProtection仍保留写能力前置及原真实guard语义。

## 候选、失败及终态

证据在持久ext4的target/verification；下表时间均为2026-10-10 UTC。

| 目录末段 / handle | 终态及用途 |
|---|---|
| adr-0462.red.gx3NfwyW / 88799 | 16:40:34 wrapper exit0；旧surface实际编译exit101、E0432/E0599 |
| adr-0462.l1.CLziwyx2 / 18623 | 16:52:04 exit101；DTO3/SPI1/Catalog1/probe4通过，plan5通过/1夹具失败 |
| adr-0462.acceptance.dW13wJ5Z / 38737 | 17:06:37 exit0；冻结56c915ee，原失败/新边界及全部相关L2通过 |
| 同目录e2e.sh / 47112 | 19:06:06 exit0；授权本机端口后仅执行三普通daemon HTTP及结果门禁 |
| 同目录postflight.py / 43491 | exit0；只读核验源码/程序/归档、清单、结果及历史失败，输出698 |

初次分页夹具一次register25项，实际触发原building<=16的第17项限制；不是
放宽产品cap，改为原25个样本逐项register→Failed，再先重验原失败。该失败
与原输出保留。随后新增真实目录交错用例，不以测试人为放宽deadline或帽。
审计脚本初次将历史状态文件误读为裸101而拒绝；原文件实际为COMPILE exit=101，
仅修正只读解析，postflight-first-failure.txt保留该终态，没有重跑产品挑绿。

原HEAD/所有tracked文件/runner从验收到E2E结束均冻结；source/runner/E2E/cases/
各程序摘要、Cargo JSON和Engine/Local/paged/普通daemon/MCP gzip全部核验。
真实程序摘要如下；MCP仅构建，不计作新MCP功能执行。

| 程序 / 受测56c915ee | SHA256 |
|---|---|
| Engine all-feature lib | a78233c2855927aa6d2155386a64300aa9640644a2a6e614daa6c45600591e07 |
| 普通dev daemon | a599188a97e9a9b106939358768178e907cbd253e37488d8fb0eb5436cc7fe6e |
| 普通dev MCP，仅构建 | 273d20f2ab34a6cdb81b59b572bdf7227a8a49f8b4929f037a8763109cc81e3a |

普通服务product-build检查正常default features、opt0/debug assertions/overflow
checks，不带fault-injection/hdd-benchmark/fuzzing。三条既有HTTP为直接消费者
回归，不能冒充尚未实现的新plan/reclaim/discard网络E2E。

## 去重覆盖与成本

| 实际范围，原默认并发 | passed / ignored | harness wall秒 |
|---|---|---|
| Engine retention_control | 98 / 3 | 153.78 |
| retention_runtime | 30 / 1 | 5.18 |
| artifact_reclamation | 19 / 1 | 43.94 |
| artifact_debt | 10 / 1 | 1.99 |
| retention_catalog_tests | 29 / 1 | 5.56 |
| HTTP retention，排除显式process模块 | 53 / 0 | 9.58 |
| Local artifact crate | 177 / 7 | 110.22 |
| index API crate | 48 / 0 | 0.00 |
| Catalog crate | 82 / 0 | 0.05 |
| control API crate | 26 / 0 | 0.00 |
| paged crate | 122 / 0 | 21.36 |
| 外部公共surface | 1 / 0 | 0.00 |
| 普通daemon HTTP build/switch/scrub | 3 / 0 | 0.65 / 1.08 / 0.64 |

合计698不同命名case（17新/681相关）；新增DTO3、SPI1、Catalog1、Local4、
原生plan7、外部surface1。精确重验/局部L1与L2重叠不累计。Local一个新父
case实际覆盖独立进程release/TERM/KILL；旧终态父矩阵再次实际覆盖40场
Error/Panic及60场Exit/TERM/KILL，均不再当独立case或新增功能数。

14项ignored不计通过：root7项（五child、CPU基准、目录CLI合同），Local7项
（四child、三持久盘性能基准）。完整root802只作inventory，实际按模块筛选；
closed18核验后仅执行其中三HTTP，剩余15项及process diagnostic四项未执行。

编译/guard wall分别为Engine41.044秒、Local3.037、paged6.038、外部surface
73.048、普通服务63.048；strict22.039、default16.038、原cross26.039秒。
验收主链16:55:52至17:06:37，10分45秒；审批等待与两链之间观察间隔不算
产品时延。harness与编译单独记录，不用执行秒数掩盖构建成本。

沿用Rust1.98.1、GCC14.2.0、原ARM64交叉链、jobs2/incremental0、持久TMPDIR
及8GiB保护。strict/default/architecture/formal-docs/product-features/fmt均通过。
cross是原workspace/all-target/all-feature编译，不是原生ARM64运行；本轮
没有重复完整workspace软件测试、production、全SDK或完整18项客户端组合。
没有专门清盘、上云或改变main用户.gitignore。

## 尚未关闭

后续2026-10-11：0463已完成下述HTTP三入口，见
[最新专项](RETENTION_HTTP_RECLAMATION_VERIFICATION.md)；以下保留0462验收时边界。

本轮只交付原生plan及共通只读SPI。plan/显式回收/Failed废弃的HTTP三入口、
五SDK/显式MCP、独立公开catch-up仍需后续单元；完整生命周期稳定L3仍待验收。
0453原四表30秒build与1秒scope慢尾根因仍开放，本轮paged122成功不冲销
旧失败，不凭一次成功修改原期限或宣称根因已修复。

双原生/互换、真实物理HDD、30对性能/RSS/P99、near-full/断电、fuzz/安全/
真实长稳及最新完整production/L3仍开放。Virtual Disk、cross及本轮预算边界
测试不能代替性能认证；未合主线/未发布，execution_ready=false。
