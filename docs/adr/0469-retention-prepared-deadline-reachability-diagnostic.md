# ADR-0469：构建准备后到期反例的阶段可达性诊断

- 日期：2026-10-11；状态：测试侧诊断已实施和执行，原失败未复现，另有相关失败开放
- 前置：0468关联L2的真实失败，192通过/1失败；不关闭历史paged慢尾

## 问题与范围

原默认并发测试real_register_fail_and_ready_expiry_after_storage_prepare_is_before_wal_and_retryable
中，register/fail已到达真实暂停并验证原key重试；build在到达暂停前返回
非预期错误，随后观察者30秒超时。现有assert未携带变体/code/progress，
不能据此认定生产错误映射、资源压力、文件损坏或测试到达性哪一个是根因。
先观察，后生产修复；不能放宽DeadlineExceeded断言、改串行或加大期限。

## 计划与细节设计

只改cfg(test)观察，复用现有真实pause hook与RetentionBuildFailure.progress。
为三个operation输出有界固定字段：operation、单调elapsed、原deadline
remaining、阶段（started/returned/entered/released）、错误enum tag、已知
类型code以及已有物理progress。字符串只能固定tag或合法有界code，不输出
原message/path、凭据、环境、任意payload；不为观测建立产品observer/clock。
打印不改变owner、先后顺序、pause、WAL、封印、清理或原断言。

明确区分：到达实际storage-prepared后过期（本反例原目标），与准备阶段已
返回/过期（另一失败，不能冒充后段已覆盖）。观察者超时前保留工作线程的
实际返回类型和progress；工作线程panic仍需有原完整终态，不把join错误
当作成功。未知错误记录tag而不是猜code，不引入产品自动重试。

先提交此设计，再实现观察；L1编译及固定输出shape/原失败精确运行一次。
若隔离通过，原默认并发失败保持开放；阶段信息准备好后，只做一次原默认
并发相关Retention诊断，不反复同候选挑绿。必要时按ADR-0459的有界sync/
PSI关联方法补实际环境证据，不把观察耗时冒充无扰动性能。

基于真实失败点另行设计生产修复和反例，保留原caller5秒、request30秒、
资源帽、输入、恢复/原key/无WAL断言和默认并发。若需要改变故障夹具方法，
必须证明覆盖等价并保留原真实到期目标，不允许改为任意Err或延长期限。

## 验证与影响

测试观察不影响0468生产行为；先用source diff和实际程序摘要证明，再复用
未变HTTP/四E2E证据，不重跑全SDK/workspace/production。受影响root严格/
default/原cross/static按最终单元执行。若生产共享预算/提交/错误映射改变，
升级直接消费者与恢复L2；通过一轮诊断不等于根因关闭或生产就绪。

沿用Rust1.98.1、原GCC/ARM64链、jobs2、持久ext4和8GiB保护；执行期间
冻结候选/程序/runner，保留0468原失败，不专门清盘/上云。不缩减全产品
功能、五SDK/MCP追平及全部L3/N/双原生/物理HDD目标。

## 执行结果与新失败

受测aa928333仅修改原deadline测试和新增独立trace模块。L1三个固定输出
合同、原失败隔离一次及root strict通过；原caller5秒/request30秒、默认
并发和全部断言未改。唯一一次默认并发组合195通过/1失败/5ignored，三个
新合同已含其中，隔离四项不重复加数；root编译867不等于全部执行。

原register/fail/build都到达真实prepared边界并在原期限后返回精确
DeadlineExceeded，原key同head重试成功。隔离build到达252301微秒，
并发1150765微秒；原0468未记录错误的失败仍开放，不能由本轮未复现关闭。

本轮新失败是原runtime持久化构建/安装/复用合同，在tests.rs:743的
publish-open返回PAGED_RETENTION_BUILD_CLEANUP，primary和cleanup均含
IO_OPERATION_DEADLINE；沿用原10秒，阶段elapsed11.823680301秒/remaining0。
完整phase和收据已存在，不能推断必是fsync、CPU、调度或原0468同根因。
没有取消失败或将其改作成功；后续只能按实际阶段进一步归因及先设计修复。

组合handle95227于02:16:33 UTC终态101；只续未执行检查，handle27654于
02:17:44 UTC终态0，default/原cross/architecture/formal/fmt通过。首L1
终态02:11:20 UTC为0；原恢复/HTTP/普通产品代码完全不变，复用0468专项，
不重新执行全SDK/E2E/production。source/runner/Engine gzip与逐case inventory
及独立postflight已核验，见[诊断记录](../RETENTION_PREPARED_DEADLINE_DIAGNOSTIC.md)。
相关L2仍未全绿、两条不同Engine失败与历史paged慢尾分别开放，
execution_ready=false；没有主线合并/发布或性能改善声明。
