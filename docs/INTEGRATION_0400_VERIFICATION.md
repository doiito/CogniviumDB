# 隔离年龄与分阶段内存边界集成计划及验收

- 日期：2026-10-08
- 状态：按d7276bfe先行计划合入ADR-0399分支6135a7fd；ADR-0400待实现及验证
- 输入：主线753e4742首轮workspace失败；分支6135a7fd含隔离年龄修复c4de2038及443项专项

## 先行顺序与边界

先记录INTEGRATION_0399实际失败和ADR-0400细节设计，再只读经典merge-tree预检及
非快进合入分支6135a7fd，保留原设计/反例/代码/报告历史。只有需求追踪文档可能发生
当前状态冲突，按受测源码分别保留，不整份选择ours/theirs。用户.gitignore不动、不暂存，
原摘要0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e保持不变。

按ADR-0400实施同一实际制品池的预算借用、真实发布后的测试压力作用域与空库启动
拒绝测试；不增加生产cap或绕过启动清理。专项完成后记录源码及实际产物，提交并
冻结主线完整HEAD，包括文档；分支443项及定向复核不冒充完整新组合通过。

## 完整软件验收

沿用INTEGRATION_0399的完整顺序：格式/架构/正式文档/gate-tools/全workspace严格
Clippy→完整workspace编译与默认并发测试（含主库、soak、660场Core进程矩阵）→
ARM64全目标/全特性交叉→production全workspace/全目标/全特性→五SDK/C ABI/MCP
合同→SDK、八配置daemon、MCP E2E。错误即停止并保存原终态；未执行不提前标通过。

Rust1.98.1、/usr/local/gcc-14.2.0、/base-devp/rust-builder-linux-musl-14.2.0、
独占target/build-main-0388.zybuLj、jobs2、CARGO_INCREMENTAL=0、ORT_DISABLE_TELEMETRY=1、
8 GiB容量保护及持久ext4/TMPDIR不变。不删除数据/共享缓存/原失败，不使用tmpfs结果
冒充持久盘或物理HDD。原阶段Cargo JSON/SHA和后续不同feature制品分别记录。

最新独立整链通过仍为8a7559d4；本轮未通过前不关闭0396～0400组合软件门禁。
真实模型、新policy重复性能、原生双架构/互换、物理HDD/断电、安全与24h/7d/30d
长稳独立开放，完整原始方案目标和execution_ready=false保持不变。
