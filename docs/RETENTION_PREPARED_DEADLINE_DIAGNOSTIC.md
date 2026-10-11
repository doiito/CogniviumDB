# Retention准备后期限诊断

- 日期：2026-10-11；状态：诊断已实施执行，相关L2仍失败，非生产完成
- 先行设计：[ADR-0469](adr/0469-retention-prepared-deadline-reachability-diagnostic.md)
- 受测：aa928333110f7b06e5a185b879f4a591918103d8
- 前轮失败：[HTTP追平验证](RETENTION_HTTP_CATCH_UP_VERIFICATION.md)

## 实现、影响与实际结果

只修改cfg(test)原deadline测试和独立trace.rs模块。固定字段记录operation、
started/entered/released/returned、原单调elapsed/remaining、错误tag/合法
有界code和已有RetentionBuildProgress。每行JSON最多2048字节，不打印
message/path/凭据/环境/payload；未知/任意错误不解析文本猜code。三个
合同验证闭合字段、脱敏、非法/过长code、固定类型tag及最大物理收据边界。
没有新增产品observer/clock、依赖或可见API，每个源文件仍小于3000行。

原测试caller5秒/request30秒、真实pause hook、WAL顺序、清理/归零、原key
重试断言和默认harness并发均保留。L1仅三个新合同和原失败隔离一次通过，
root all-target/all-feature strict通过。随后唯一一次原默认并发Retention
组合：**195通过/1失败/5ignored**，完整201个唯一ID与执行逐项一致；
root编译867仅是清单，不算867通过。隔离四项和三个新合同已包含在组合
通过数，内部WAL/进程矩阵也不额外加数。本轮不是完整L2验收成功。

## 原失败本轮未复现

`engine::retention_control::build::tests::deadline::real_register_fail_and_ready_expiry_after_storage_prepare_is_before_wal_and_retryable`

三个operation各四事件，真实entered时原期限仍未过期，released/returned时
remaining0且返回精确DeadlineExceeded；WAL/head/准备状态/父费和原key重试
断言全部实际通过，不用输出代替断言。

| 操作 | 隔离entered微秒 | 默认并发entered微秒 |
| --- | ---: | ---: |
| register | 3832 | 3810 |
| fail | 787 | 357 |
| build | 252301 | 1150765 |

两次build失败进展一致：admitted23027、completed23026、read17942、write5084、
data122、metadata101、failed/cancelled0；remaining candidates9999954、
logical I/O137438944717。这里是预期过期反例的失败收据，不是吞吐或延迟
优化证明。原0468失败没有实际error类型/code，不能根据隔离或本次组合
成功认定它是某种错误、关闭根因或覆盖原失败终态。

## 新观察到的独立失败

`engine::retention_runtime::tests::persistent_artifact_is_scrubbed_caught_up_installed_and_reused_without_second_open`

在原tests.rs:743 unwrap失败；实际StableError为PAGED_RETENTION_BUILD_CLEANUP、
retryable=false，primary和scratch cleanup均包含IO_OPERATION_DEADLINE。
这是实际执行失败，不能因为其他195项成功而略过，不能与0468未记录类型的
失败或历史paged两项慢尾合并成已知同根因。

原10秒总期限不变。已有bounded phase trace capture_failed=false：profile
elapsed2.9519毫秒，exhausted-publish按原BUDGET_EXCEEDED反例在4.5333毫秒
结束，随后publish-open在elapsed11.823680301秒返回失败、remaining0；
receipt data29、admitted/completed70863、read70108、write755、metadata10、
unclassified/failed/cancelled0。receipt不包含等待时延，不能由这些计数判定
11.82秒来自fsync、其他I/O还是调度/锁等待。cleanup包装失败也不是自动
删除成功或可安全重试证明；保留fail-closed和后续有治理恢复边界。

本轮I/O PSI some/full avg10从6.79/6.04升至22.84/22.28，avg60从3.58/3.34
升至37.33/36.35；共享机器环境只是相关观察，不是单项测试的因果或SLA。
没有为了碰到绿灯重复全组合，也没有延长10秒或改为任意Err。

下一步按已出现的publish-open阶段做窄范围、原期限下的同步等待归因，
优先复用已有phase/实际scope收据并关联有界fsync/fdatasync证据。先区分
真实I/O等待与其他间隙，再设计生产优化及确定性反例；不先修改错误映射、
删除同步、补预算、串行化或增加隐式重试。新观测不复现也不能关闭这条失败。

后续0470已补可关闭的固定阶段墙钟及同步关联，23不同专项通过；原10秒
精确用例一次通过，publish-open约169.56毫秒，13sync重叠140.553毫秒。
它没有重现本轮11.82秒并发失败，不关闭本记录的失败，见
[最新同步诊断](RETENTION_PUBLISH_SYNC_DIAGNOSTIC.md)。生产代码未改，没有
重新跑全Retention/SDK/E2E或删除同步/放宽期限。

## 证据、检查和成本

证据在本worktree的target/verification/adr-0469-l1及adr-0469-l2，包含
完整Cargo流、命令、source/runner摘要、Engine gzip、所有阶段输出、PSI、
逐case清单和postflight。验收期间冻结候选源码/文档/runner，先确认实际
handle/终态再继续，没有因观察超时重启。

- L1终态：02:11:20 UTC exit0；编译42.043秒、原隔离harness15.95秒。
- 组合handle95227：02:16:33 UTC exit101，harness232.83秒/guard233.071秒。
- 仅续尚未执行检查handle27654：02:17:44 UTC exit0，default/原ARM64
  cross/architecture/formal/fmt通过；default10.036秒，cross约11秒。
- Engine SHA256：1146891e7b21969f113b21ba9f3083754ff064c127d8bf124874993c86cd37b9。
- 独立postflight exit0，JSON SHA256：25ca2eff7a7eb6991002988e583e8ef0f695544a071b7e131a15e5a57391a685。

postflight核对完整201唯一ID、195/1/5、原失败本轮通过及新失败、两组12个
真实事件、源差异/runner/程序与归档同摘要和所有终态；不重跑产品，不算
新增产品case。累计wall不代表开发时间占比或性能收益，观测自身有开销。

相对5a12b7a7生产差异为空，原0468普通daemon/MCP及HTTP行为不失效；
因此不重建未变普通产品/重跑四E2E、全SDK或production，不把旧成功移记为
当前失败模块全绿。后续生产共享预算/提交/清理变更须升级直接消费者和恢复
验证。Rust1.98.1/原GCC14.2.0和ARM cross、jobs2/incremental0、持久ext4
及8GiB保护未变；main用户.gitignore SHA仍
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

磁盘仍充足，未专门清理/上云。ext4 Virtual Disk不等于物理HDD、cross不等于
原生ARM64。两条Engine失败、历史paged慢尾、五SDK/MCP追平、全23组合/
全SDK/production稳定L3、双原生/互换/HDD/质量/30对性能/长稳/安全/fuzz
等全部N仍开放；未合主线/发布，execution_ready=false。
