# ADR-0459：分页期限原并发阶段诊断

- 日期2026-10-10；状态：原并发阶段诊断已执行，尚无原慢尾根因修复证明
- 前置0453两项失败、0454隔离诊断；execution_ready=false

## 目标与裁决原则

上一单元0458已完成Go/Java scrub专项，当前主任务继续处理阻止组合验收的
原分页30秒build及1秒scope失败。0454只取得隔离成功时fsync，不能证明
并发失败的因果。本次补足两项测试的阶段身份与同步等待关联，执行一次原
paged完整默认并发诊断，不能只重跑隔离项碰运气或改串行参数。

本次先只改变测试侧观测，不改生产路径。测试保留原30秒/1秒、全部输入、
资源帽、记录/run数量、真实source replay等待、所有debt/恢复/父费断言及
默认harness并发。不得把早期到期改称已经覆盖后段，也不放宽任意断言。

## 细节设计

新增cfg(test)独立TestStageTrace模块，只在显式测试环境开关启用。每个
event输出一行带固定前缀的JSON：完整test名、测试私有root、进程/线程名、
stage、墙钟纳秒（字符串）、单调elapsed/原deadline remaining微秒以及
当前source calls/error code。没有任意凭据/环境/读写payload，也不建立
新产品observer、clock、API、配置或依赖。阶段输出不参与生产资源收据。

四表场景只在实际构建前/后记录根目录、原deadline及结果；1秒场景分别
记录profile完成、原deadline开始、first replay到达/实际等待结束、publication
返回、原operation receipt可读性和recover结束。first replay事件来自真实
scan_table调用，不伪造calls或预先造scratch debt。原断言次序保持，失败前
仅读取operation.receipt，不提前seal/改变owner清理。额外记录不替代assert。

诊断runner冻结候选及程序，在持久ext4/jobs2/incremental0/8GiB保护下编译
一次paged lib harness并从完整成功Cargo JSON选择实际程序；生产依赖自
3f752559未变须用git差异证明。普通生产default检查与strict仅受影响paged，
原cross/static在单元结束执行，不跑workspace/production/全SDK/E2E。

先核对完整inventory，再在原默认并发执行整个paged lib一次。strace仅本次
子树fsync/fdatasync、绝对时间/fd路径/耗时，不跟踪任意内容或进程参数。
前后I/O PSI与同程序/源码/runner摘要保留。完整harness与trace分别检查终态，
工具权限失败不算行为失败；不得因观察超时重启。并发trace可能有unfinished/
resumed，分析须成对处理，不能静默丢行；原件私有保存并明确观察开销。

## 验证卡、风险与后续

L0 diff/fmt/正式文档；L1仅受影响测试编译及诊断输出shape/阶段审查；L2为
一次原默认并发paged模块（当前116原合同，不减少样本）。本次无生产改变，
0458及其他SDK/Engine结果不失效。执行wall、编译、guard、观察/审批等待
分别记录，不称作无扰动性能或物理HDD认证。

若复现，结合真实stage/root/thread与sync区间区分创建/owner publication/
run/cleanup、实际等待/其他CPU与调度时间；只有受控证据才设计生产修正。
若未复现，记录此轮条件与边界，原失败仍开放；不无限重复同源码去挑绿。
1秒原断言若因阶段到达性不可保证，后续必须另行先设计覆盖等价的受控
故障方法，保留实际到期/原累计预算，不偷换成任意Err。任何耐久/共享预算
生产修正都需先反例、各切点耐久语义与恢复/消费者L2；新默认I/O策略还需N。

原两失败、公开catch-up/reclaim、完整L3/18进程/production、双原生/物理
HDD/质量/30对/RSS/P99/安全/fuzz/长稳仍开放。不把诊断通过标记为产品完成。

## 实际结果与失败保留

设计0cb92be7，受测e545dbf7，仅测试侧观测与独立诊断工具，无生产策略/
同步屏障/期限/输入/断言改变。证据target/verification/adr-0459.concurrent.eFSWQpZ2，
保留完整命令、源/runner/工具/程序摘要、成功Cargo流、paged.gz、原trace、
阶段输出、I/O PSI和分阶段wall。程序SHA为
676dcfec29996749fd81c313b87c624642bcb2a3d5898ecf593776add9a530e5。

首runner/handle43413于14:55:51 UTC exit1：工具8、strict及编译已通过，
但--list --format terse少了原清单末尾summary，字节cmp失败，尚未执行
产品。116个ID完全相同，不降低inventory检查；续跑resume.sh改回原--list，
exact cmp成功，复用已核验程序，只执行未完成阶段。handle4074于15:06:16 UTC
exit0；default/原ARM64 cross/架构/正式文档/格式通过。postflight.py实际exit0，
仅核对原终态/全部116唯一ID与原inventory/gzip/源码/runner及阶段统计，不
重跑产品。首失败原样保留，不冒充产品行为失败或重新启动仍活跃的进程。

本次原默认并发116通过/0失败/0ignored，实际harness30.47秒，guard31.040秒；
工具新增8通过，strict3.040秒、测试编译5.038秒、default3.037秒、cross15.038秒。
未改RUST_TEST_THREADS，保留原30秒/1秒及全部真实场景。nproc/工具版本/
持久ext4/jobs2/incremental0/8GiB环境已记录；审批/观察时间不是产品耗时。

关联工具精确处理641对unfinished/resumed，无遗漏；全trace2137次同步累计
57.390522秒、最大113.213毫秒。累计含不同线程重叠，不等于harness wall。
14个阶段事件对应三个真实attempt：

| 原场景 | 同步 / 真实阶段结果 |
|---|---|
| 28记录四表build、原30秒 | 52次sync/2.499717秒；总阶段2.716203秒；source4→8；成功时剩27.283695秒；其中28个run sync累计1.308102秒 |
| 原1秒scope、resident | 实际first replay、wait expired、publication return、recover完成；source4→5；返回ARTIFACT_WRITE；阶段1.014222秒，内含1次sync/37.900毫秒，原期限剩0 |
| 原1秒scope、external | 实际first replay、wait expired、publication return、recover完成；source4→5；返回IO_OPERATION_DEADLINE；阶段1.007129秒，内含4次sync/125.241毫秒，原期限剩0 |

本轮两场均实际生成debt、按新账户恢复并保持旧账户收据不变，原断言均通过。
scope非sync时间主要含刻意等待到期，不能称为CPU开销；其余间隙仍可能含
调度/其他I/O/观察。模块前PSI avg10 some/full0.97%，后29.89/29.86%，并非
0453原75%～80%条件。没有重现旧失败，不能把环境差异当唯一因果或关闭
旧30秒build/早于replay到期问题，也不无限重跑同候选挑绿。

阶段证据另暴露错误语义风险：resident到期路径返回ARTIFACT_WRITE，而
external返回IO_OPERATION_DEADLINE。代码审查发现locator scratch writer、
data/tree emitter及三个range reader直接StableError::new(..., io.to_string())，
丢弃内嵌StableError code/retryable，并绕过已有common::io_errors::stable_io_error。
该边界是确定存在的代码问题，确切输入/传播及HTTP效果须新增确定性反例证明，
不从本trace推断未观察的底层error message。下一单元先设计再修正这些I/O
错误边界、实际governor预算/期限/容量分类及直接消费者合同；本次不改产品。

诊断开销存在，Virtual Disk不作为物理HDD或SLA；没有删同步、放宽期限/预算/
并发、专门清盘或上云。原两个失败保持开放、execution_ready=false；不合
主线/发布。新生产改动后相关结果需按影响失效，旧124项诊断不能当作修复验收。
