# 共通物理读保护、备份所有权与预付清理稳定批次集成

- 日期：2026-10-08
- 状态：bea47efb先行计划后753e18a0无冲突合入；ab409263一次L3已失败，未验收
- 输入：主线0183f5aa，分支b5a4f998（实际L2源码52c4b019），共同祖先0183f5aa

## 范围与原证据

纳入ADR-0408跨Store/进程目录保护、独立source实际父内存所有权及有界
BackupPlan owners；ADR-0410真实eager瞬时费用边界；ADR-0411原父池预付
隔离SPI和全部持久Index发布调用方。分支已组合主线ADR-0409，无生产冲突。
按先行设计实现，52c4b019的283项L2及strict/原ARM64 cross已11:19:31 UTC
终态0；此前模块88/1失败、消费者110/1失败及0407 L3失败均保留，不拼绿。
旧eager夹具及真实1字节压力清理已修复，未增cap/deadline或重复慢恢复矩阵。

这个稳定批次包含相互关联的物理保护、备份和失败清理单元，不是每次小补丁
的全量回归。先提交本计划，再合并分支；保留主线用户.gitignore原SHA，不
暂存或覆盖。合入后报告仍绑定实际L2源码，不能冒充主线完整软件通过。

## 一次完整软件L3

冻结最终HEAD/源码/文档及新文件集，唯一持久证据根，固定Rust1.98.1、GCC
14.2.0/原musl链、jobs2和8 GiB容量保护。原验收脚本沿用完整workspace/
全目标全特性strict、production、SDK/ABI/MCP和八配置daemon及SDK/MCP E2E。
Cargo JSON实际程序统一绑定；每组产物初次绑定一次，整链结束复核，不在
首次绑定后立即重复全量hash。没有缩减测试矩阵或改变产品期限。

确认实际handle后后台运行，观察超时不重启；期间不得改主线冻结内容，
必要开发另用独立分支/target/数据。失败保留终态并针对影响修复，不重启旧链。
该链不能证明原生ARM64/HDD/模型质量/配对性能/安全/长期等N认证。

公开Retention生命周期、逻辑回收WAL前all-or-error共享claim、历史预算、
Ready恢复和有界quarantine债务仍开放；物理pin不是该逻辑claim。全部原始
生产范围保持，execution_ready=false；不得以本批次验收替代全产品完成。

实际merge未改用户.gitignore，SHA仍为
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。
唯一证据根为integration-0411/software.94hY3NWU；提交当前正式状态后绑定
最终HEAD再启动，运行期间报告冻结，阶段/终态以原日志及实际handle核实。

## 实际终态（保留失败）

真实handle7291已确认2026-10-08 11:49:29 UTC退出101。受测源码ab409263，
源文件及runner摘要复核通过，用户.gitignore仍为原SHA。fmt/architecture/
formal/gate-tools/全workspace严格Clippy及workspace no-run build通过；
workspace实际执行68个target：1006通过、1失败、29忽略。这是失败前缀的
实际计数，不是完整workspace通过，忽略项不计覆盖。

失败为RecoveryPack namespace::tests::inventory_is_streaming_gap_safe_quantized_and_retryable，
在成功路径unwrap得到IO_ADMISSION_TIMEOUT，夹具default_wait_millis=1。
其受测程序SHA为ce8560819f78f035c0118a549a4ef5cc1aa3c815d7356df75f6d7383bc9893f5。
后续ARM64 cross/production/SDK/ABI/MCP及所有E2E未执行；不能继承旧基线。
保留workspace.stdout/stderr、software-stages.log和所有原输入/产物绑定。
不重启旧runner、不放宽1毫秒期限；先做精确用例诊断，再决定受影响验证。
独立分支ADR-0412/0413的新设计与实现不属于本次失败源码，另行验收。
