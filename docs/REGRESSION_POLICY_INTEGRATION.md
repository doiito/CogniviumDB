# 分层回归规则主线集成计划

- 日期：2026-10-08
- 状态：先行计划468b9b52，已以063d3308合入；仅文档/开发规则，无生产源码变更
- 输入：主线ff9cc1b8，策略分支39842729（先行设计d0ea3b59）

主线software.pgRORgPw已经08:28:35 UTC终态0，实际handle96695确认退出；原受测
源码摘要复核通过，不再冻结运行。workspace/严格检查/固定ARM64交叉/production、
五SDK/C ABI/MCP合同、SDK及八配置daemon/MCP E2E通过；生产认证另行验证。

计划先提交本文，再合并feat/regression-policy。经典merge-tree已经核实无冲突；
新增AGENTS与策略/ADR0405、TESTING入口及追踪一行，未改Rust、脚本、workflow
或运行输入。仅L0差异/正式文档/引用存在检查，不为纯文档重跑完整软件链。
合并后更新完整软件链终态与追踪摘要，继续绑定实际受测ff9cc1b8而非新文档HEAD。

保留用户未提交.gitignore，不暂存、不覆盖；摘要必须仍为
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。
失败历史、不包含的分支实现与全部未关闭生产门禁保持不变；CI自动分层仍待实施。

实际无冲突合并完成；L0 diff/正式文档/策略链接目标检查通过，用户.gitignore
仍为原摘要。没有重新构建或运行产品回归；后续开发遵循根AGENTS和分层策略。
