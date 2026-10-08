# 候选生命周期与容量观测修正集成计划及验收

- 日期：2026-10-08
- 状态：已按c97645d6先行计划以0149b599合入a4a34005；新完整软件链尚未启动
- 输入：主线d0a04bfe，ADR-0402实现4a2ab512及220项专项；分支ADR-0401实现1b87e2dc及230项专项

## 先计划再合入

分支真实Ready/Active/Retired候选已在原调用方预算及实际父池下完成FullArtifact/
catch-up，230项专项与严格/交叉/静态/工具门禁于05:36:45 UTC退出0，原四轮失败
保留。主线容量修正220项专项于05:16:29 UTC退出0；二者不是同一组合，不能相加
或继承8a7559d4的完整软件通过。本计划先提交，再只读经典merge-tree预检与非快进
合并分支报告提交；只有需求追踪文档可能冲突，分别保留主线失败及分支实际结果。

合并不能覆盖用户.gitignore，不暂存它；摘要保持
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。
合并后更新当前追踪摘要及已合入状态，再提交所有正式文档并冻结完整受测HEAD。

## 完整软件验证

沿用原顺序及真实阶段退出码：格式/架构/正式文档/gate-tools/严格Clippy→完整
workspace全目标全特性测试编译与默认并发测试（含主库、soak及660场Core矩阵）→
固定工具链ARM64交叉→production全workspace全目标全特性→五SDK/C ABI/MCP合同→
SDK、八配置daemon和MCP E2E。失败立即停止，保存源码/Cargo JSON/实际程序SHA、
命令/日志/阶段及runner终态，未运行不标通过；运行期间不改变主线源码或文档。

Rust1.98.1、GCC14.2.0、原/base-devp/rust-builder-linux-musl-14.2.0保持不变；主线
独占target/build-main-0388.zybuLj、jobs2、CARGO_INCREMENTAL=0、ORT_DISABLE_TELEMETRY=1、
持久ext4/TMPDIR和8 GiB保护。验证E2E需要本地监听权限；不去云端重做本地可测项目。
不放宽30秒组件期限、真实内存cap、容量/ENOSPC、配对60秒/4 GiB及现有性能门禁。

753e4742及3dc95d0c两轮完整workspace失败保留，后者04:10:48 UTC终态101；容量
修正专项不能覆盖它。新链根将在冻结后创建于target/verification/integration-0401/。
ARM64交叉不是原生ARM64，ext4 Virtual Disk不是物理HDD。公开Retention生命周期、
共享lease/Ready恢复/历史父预算/verified-prefix、有界隔离树，以及真实模型/质量/
RSS/P99、新policy重复性能、双原生/互换、物理HDD/断电、安全及24h/7d/30d长稳
仍开放；原始方案所有功能目标不变，production-complete execution_ready=false。

## 实际合并及下一步冻结

经典merge-tree确认共同基线3dc95d0c，实际非快进合并0149b599无冲突完成，包含
分支a4a34005、真实候选实现1b87e2dc与主线容量修正4a2ab512；原失败及各专项
范围全部保留。用户.gitignore原摘要不变且未暂存；主线正式文档已记录已合入与
新完整链待验，不称运行中。本状态提交后创建独立software证据根并冻结新HEAD。
