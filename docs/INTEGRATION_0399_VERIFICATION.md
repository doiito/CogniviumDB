# 累计源预算、有界枚举与逐成员清理集成计划及验收

- 日期：2026-10-08
- 状态：按先行计划c3ab4855以b486fa9e完成合并；受测753e4742首轮workspace失败终止
- 主线输入：f4f6c9c7，受测8a7559d4基础软件整链已通过
- 分支范围：ADR-0396固定源累计工作、ADR-0397有界目录及ADR-0398逐成员owner-last清理

## 合并前提与顺序

ADR-0398完整专项终态及实际源码/产物复核通过后，先提交实现与报告，原失败保留。
使用经典三方merge-tree只读预检，确认main新增文档与分支细化之间的冲突；验证记录与
需求矩阵按受测范围逐项协调，不整份丢弃任一侧。非快进合并保留先设计再实现的历史。
用户.gitignore保持原摘要0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e，
不暂存或修改；不清理任何用户数据、共享缓存或失败现场。

SortPlan增加真实清理预付峰值；run头中的计划摘要随之改变。两个新golden同时通过
独立对照：只还原旧计划摘要及header CRC，即必须重现旧完整文件摘要。记录旧失败和
新证明，不扩大请求内存上限、不增加持久格式兼容层，不把old golden当作当前全部验收。

## 冻结组合验收

1. 合并后提交当前状态与固定验收入口，然后冻结主线包括文档的完整HEAD与源码摘要。
2. 格式、3000行/依赖方向/固定工具链门禁、正式文档、gate-tools、全workspace严格Clippy。
3. 完整workspace/all-target/all-feature编译及默认并发测试，含主库、所有索引消费者、
   soak与既有660场真实进程故障矩阵；任何失败记录终态，后续不提前标通过。
4. 原GCC14.2.0及ARM64 musl工具链全目标/全特性交叉。交叉不计原生ARM64执行。
5. production全workspace/全目标/全特性，五SDK、C ABI（C11/C++17共享/静态及
   ASan/UBSan/LSan=1）、MCP合同、SDK/八配置daemon/MCP E2E。
6. 每阶段与链末复核冻结源码，以实际Cargo JSON及SDK/服务入口绑定各阶段产物。后续
   不同feature入口会重建同名程序，记录各次原摘要与实际E2E摘要，不伪装为单一制品。
7. 完整终态后才更新验收记录和需求矩阵；分支专项不是完整组合通过。

沿用主线独占target/build-main-0388.zybuLj；唯一持久ext4证据目录与TMPDIR，Rust1.98.1、
GCC/usr/local/gcc-14.2.0、原/base-devp/rust-builder-linux-musl-14.2.0链、jobs=2、
CARGO_INCREMENTAL=0、ORT_DISABLE_TELEMETRY=1及8 GiB容量保护不变。失败重跑使用
新唯一证据目录，源变更先设计、测试和提交；不得覆盖失败或扩大原限额隐藏回归。

## 未关闭的产品要求

这轮接通累计源预算、治理目录与成员删除、预付Drop内存及进程故障恢复。它不完成
公开Retention注册/构建/激活/回滚/清理/健康的Rust/HTTP/SDK/MCP控制面，也不完成
Ready前孤儿处理、Ready/Retired opener、历史父预算、共享代际lease或投影/排序CPU。

真实信号终止不等于设备断电，持久Virtual Disk不等于物理HDD；原生双架构/互换、
真实模型质量、当前policy配对性能/RSS/P99、安全与24h/7d/30d长稳独立开放。
完整目标仍为原方案所有特性及生产级要求，production-complete execution_ready=false。

## 实际合并与冻结入口

主线b486fa9e非快进合入分支9954a616；合并前使用经典merge-tree只读预检，源码无
冲突且合并后crates/src与分支一致。三个文档冲突逐项协调，保留0395整链终态、0396～
0398各专项及原失败，修正追踪表中已合入/尚未合入的矛盾与0398已经关闭的进程恢复项。
合并前fmt、架构/3000行/固定工具链及正式文档门禁通过，未暂存用户.gitignore。

新唯一证据目录为target/verification/integration-0399.841ldpcc/，持久ext4而非tmpfs；
入口run-software.sh。该目录的merge-tree.txt保留原始预检。受测源码为本记录提交后的
完整HEAD，以source.txt和source-files.sha256绑定；开始、各阶段与链末复核HEAD及源码，
新增未跟踪源码列表亦冻结。容量155,297,476,608 B（合并前观测），仍须逐阶段实时保护。

冻结时尚未执行新链，不能以分支428项或旧8a7559d4通过替代；实际终态如下。

## 首轮实际失败与诊断

受测753e47425a92a3772edc84cd3b4283ebaf62014e，00:44:28 UTC启动；fmt/架构/
正式文档/gate-tools/全workspace严格Clippy及完整测试编译均退出0。workspace阶段
于01:14:45 UTC退出101，runner随后TERMINAL exit=1（stage用test判断而非传播101）。
主库518通过/1失败/5忽略，失败是online_memory_rejection_returns_backpressure_without_catalog_commit
在index_artifact_memory_tests.rs:108的Database::open收到ARTIFACT_MEMORY；原1字节
夹具不足以支付ADR-0397新增启动清理峰值，尚未到在线构建的原目标阶段。

完整workspace未通过；后续soak/660场Core矩阵、ARM64交叉、production/五SDK/
C ABI/MCP及全部E2E未执行，不再标记运行中。原命令、stdout/stderr、stage/runner终态
及源码/产物绑定全部保留；诊断前source-files.sha256复核通过，.gitignore原摘要保持。
按ADR-0400先设计分阶段真实内存夹具，再依INTEGRATION_0400独立验收，不绕过清理
收费、增大生产默认cap、删除原隔离/重试断言或覆盖失败日志。
