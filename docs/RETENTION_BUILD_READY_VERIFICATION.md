# Retention固定源构建到Ready验证

- 日期2026-10-09；先行设计0abb7e83 / ADR-0438，精准暂停补充设计6113598d
- 实施6589f157；ed821f74同时含生产恢复阶段拆分，不是纯测试提交
- 受测最终源码016587df；状态：原生实现及专项通过，默认并发L2失败未关闭
- 分支feat/retention-runtime-spi；未合主线/未发布，execution_ready=false

后续ADR-0439已以确定零I/O反例设计/实现源回放预检，新候选bd41c29d的原
runtime默认并发29项及所选L2通过，原Ready20/33/3矩阵补验通过，见
[最新验证](RETENTION_REPLAY_PREFLIGHT_VERIFICATION.md)。本篇记录的是016587df
的真实失败和证据，不追溯修改；历史间歇根因不因一次新通过全部关闭。

## 实现与影响

独立严格control DTO；Engine build拆admission/session/publication/receipt，
组合实际registry、固定历史authority、原父预算、External Sort、ArtifactStore、
FullArtifact final-open和Integration/WAL/审计。source pin与ADR-0437同一昂贵
permit保留至Ready或退出；重放先于permit/源/文件，真实subject和全部限制
参与摘要。原持久格式、默认并发、期限/cap及命名故障样本不变。

`recover_interrupted`先保存实际exact-seed quarantine receipt，后续重建失败
仍报告moved_bytes。`run_engine`保留原Engine错误，不让observer退出期限覆盖
WAL异常；提交后过期不回滚。输出和错误owner保留原费用。engine.rs 1504行，
新生产模块不超过162行，测试按合同拆分，不靠排除文件满足3000行门禁。

仅cfg(test)一次性DB私有槽在真实Storage prepare后/原最终期限前暂停，有界
channel、30秒夹具等待，不持槽锁等待；产品/daemon没有字段、调用或开销。
原最后取消边界不变；不是用WAL AppendBegin冒充Storage后的暂停点。

## 实际终态与保留失败

证据位于本分支target/verification，各链冻结HEAD/全部tracked源码及runner，
保留实际argv/inventory/Cargo JSON/程序SHA/归档/stdout/stderr/终态。

| 候选 / 证据根 | handle / UTC终态 | 结果 |
|---|---|---|
| 6589f157 / adr-0438.iteration.b1pAfMV3 | 90104 / 12:17:00 exit101 | 正常Ready通过；空四表夹具违反retention成对字段规则 |
| ed821f74 / adr-0438.completion.yBwWQvuQ | 89308 / 12:23:48 exit101 | native/lifecycle/admission通过；Panic后测试再次取得已poison的WAL Mutex |
| 016587df / adr-0438.boundaries.GldAVklQ | 42314 / 12:33:58 exit0 | 原WAL20、进程33、精准prepare后到期3及新DTO3通过 |
| 同016587df / adr-0438.l2.WdGe24aw | 81467 / 12:38:51 exit101 | build16通过；runtime默认并发28通过/1项原10秒期限失败 |
| 同016587df / adr-0438.consumer-completion.HIUWGUvR | 42732 / 12:43:39 exit0 | 旧/新精确诊断、剩余调用方及strict/static/原cross通过；不覆盖上一失败 |

两个首轮夹具修正不放宽产品：空表仅同时取消class/until；WAL仅改成注入前
捕获controller，再通过clone检查was_triggered。保留产品poison/fence及全部点。
边界收敛后只补原失败、未执行项，再一次模块L2；未重跑全workspace/production/
全SDK/MCP/E2E、原Storage/WAL组件全量或无关N。

## 覆盖及去重

新增22个具名测试成功：lifecycle6、admission10、DTO3及三个矩阵parent测试。
矩阵parent包含WAL10点×Error/Panic=20、10点及final-open间隙×Exit/TERM/KILL=33、
真实register/fail/build的prepare后过期=3，共56场景，不另算56个测试。
ignored child仅由parent显式启动，不当作普通测试成功；其他未执行helper不计。

| 范围 | 通过 / 失败 | 程序wall秒 |
|---|---:|---:|
| 最终候选build lifecycle/admission | 16 / 0 | 39.61 |
| 新WAL / 进程 / 精准prepare期限矩阵 | 各1 / 0 | 34.41 / 48.54 / 16.57 |
| runtime默认并发 | 28 / 1 | 50.92 |
| projection / 原control / Catalog | 12 / 19 / 29通过 | 1.16 / 2.75 / 5.72 |
| recovery / backup / Claim转换 | 13 / 2 / 5通过 | 8.63 / 0.16 / 7.02 |
| index幂等 / feedback / consolidation / deletion | 1 / 3 / 6 / 11通过 | 0.43 / 4.87 / 6.65 / 0.00 |
| Engine publication / WAL / 原HTTP retention | 3 / 5 / 14通过 | 2.08 / 9.54 / 1.20 |
| runtime组件 / Paged factory / 全control DTO | 16 / 26 / 10通过 | 0.00 / 15.96 / 0.00 |

全DTO10包含新增3；扣除此重叠，除runtime外相关回归172不同用例成功。
runtime默认并发的1失败保持开放；后续旧/新隔离各1只是诊断，不增加去重
覆盖、不把失败模块标绿，不将这些分段成绩拼成完整L3或产品生产认证。

正常路径证明真实Ready/原target/base/delta/无Active、audit/outbox及费用归零；
非零head空四表、登记后业务写+checkpoint历史捕获、构建期间写、失去易失
收据后原源重建、未知seed无覆盖、显式fail竞态、busy重试/预算不充值、所有
字段及身份漂移、原服务器cap/父费用压力、read-only及DB drop后费用有具名断言。
Ready精确收据在Failed→Reclaimed、held permit、重启和backup后仍原commit/trace。

WAL/进程中断恢复head2或3，同generation/key最终仅Ready3；head2必须报告
实际隔离字节，head3重放不重新构建。final-open间隙必须head2。Exit86、TERM15、
KILL9、独立PID均实际断言，最后完整打开/verify；不把进程终止当成硬件断电。
prepare后过期证明三真实入口WAL/Storage/head/audit/outbox/receipt不变，prepared
gate释放且ready不fence；同key重试成功，build重试报告真实隔离。关闭ADR-0436
这一精准交错缺口，不泛化为全部提交路线的完整故障/信号矩阵已完成。

## 默认并发失败诊断，仍开放

`persistent_artifact_is_scrubbed_caught_up_installed_and_reused_without_second_open`
在tests.rs:741失败，原10秒绝对期限不变。已有阶段观察：profile约3.13ms，
exhausted-publish累计2.956s，publish-open累计10.138s失败；失败前实际I/O/
metadata保留。运行后读取系统I/O pressure avg60 some/full约29.47/29.19%，
提示共享设备等待可能相关，但不是充分的根因证明。

解压并SHA核对30825884归档原程序，在相同当前主机/持久盘原参数精确运行：
旧2.94s，新2.78s；新publish-open累计0.957s。`git diff 30825884..016587df`
中runtime/Paged/ArtifactStore实现及原用例未变。隔离成功不能替代默认并发
失败，现有信息不能排除资源竞争或间歇性产品路径；不改deadline、cap、默认
并发、样本或挑绿重复，不宣称已修复。HTTP开放/主线集成前需先定位并完成
所需默认并发验收；本轮不通过源码无关的大规模重跑掩盖它。

## 身份、成本与环境

| 实际程序 | SHA-256 |
|---|---|
| 最终Engine | 54de80a6d747f672e4667f47ff9d72ced55561a4520a58665f9f3b2470b876c4 |
| 旧Engine仅诊断 | 735d0dc9b30043af16eac52d2035fedbb764e72384e8e7a9f5783274828dc80d |
| runtime组件 | 5055820003d256b10f84bfe8dcaa26c4b85f87acdc6635630e551ec13fc48462 |
| Paged factory组件 | 225ef4b8cba8e71266ead5a29e0a25d23b511df9b5a92beb7a88635ed01b2966 |
| control DTO组件 | f0fb29c7dfb7cdf7b1a821e6fc60d488ca1f72ccb2e9815a710f7504c30e0bb8 |

最终Engine Cargo34.99s/guard36.041s；root all/default strict guard11.038/10.039s，
DTO strict2.037s、原cross13.037s。两组件no-run JSON先绑定再运行，程序SHA与
归档前后核对；cross是交叉编译，不是ARM64原生。阶段wall含guard采样，不是
SLA/性能基准；未重复编译已绑定的Engine来换过滤器。

Rust1.98.1(48a229ceaefd4985c50990b14116b6d856af0985)/LLVM22.1.8，
GCC/usr/local/gcc-14.2.0、原/base-devp/rust-builder-linux-musl-14.2.0脚本；
jobs2/incremental0/8GiB保护、持久ext4/dev/sdd1共享Virtual Disk，不是物理HDD。
未专门清盘/上云/删除产物；main用户.gitignore仍
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

## 后续门禁

默认并发原期限失败和原间歇根因、HTTP build/全部写生命周期、五SDK/MCP管理写、
长稳窗口预检、新组合L3/production、双原生/互换、物理HDD、30对/RSS/P99、
断电/安全/fuzz/长稳仍开放。本单元没有新增网络路由/SDK写合同，不伪称已有
实际daemon build E2E。完整原始功能与生产认证目标不变。
