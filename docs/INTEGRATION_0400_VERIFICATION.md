# 隔离年龄与分阶段内存边界集成计划及验收

- 日期：2026-10-08
- 状态：按d7276bfe先行计划以4a0f3cf5合入ADR-0399；3065e17d实现ADR-0400，151项专项通过；受测3dc95d0c完整workspace于04:10:48 UTC失败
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

## 合并与专项实际结果

唯一需求追踪文档冲突已按原源码范围保留workspace真实失败和ADR-0399专项，非快进
合并4a0f3cf5完成；未覆盖失败或暂存用户.gitignore。3065e17d随后按设计实现实际
账本借用及分阶段压力。151项专项、全workspace严格Clippy、固定工具链ARM64交叉及
静态/工具门禁通过，见[内存边界专项](ARTIFACT_MEMORY_BOUNDARY_VERIFICATION.md)。
主专项02:53:59 UTC终态0、补充02:55:26 UTC终态0，不等于完整workspace已经通过。

新链证据根为target/verification/integration-0400.KxZRYfHY/；本记录先提交后冻结，
完整受测HEAD和逐阶段实际终态写入独立runner证据，运行期间不修改主线源码/文档。
本记录提交时尚未启动新完整链，不提前标记运行中或通过。

## 新组合首轮实际终态

受测3dc95d0c5a39eab7887993af7d3f9e1b0e659f64，software.FZQxelF0于03:47:02 UTC
启动；静态/工具/严格Clippy及全workspace测试编译通过（编译03:55:26 UTC退出0）。
workspace于03:59:33 UTC启动，04:10:48 UTC阶段和runner均退出101，已停止。
resource-governor组件66通过、1失败、4忽略：filesystem容量夹具比较两个独立statvfs
样本，free bytes相差4096；不是已修复的在线制品内存用例失败，主库尚未执行。
后续soak/660场Core矩阵、ARM64交叉、production/五SDK/C ABI/MCP及全部E2E未执行。

源码SHA和主线只有用户.gitignore改动已复核，原命令/日志/实际Cargo JSON与阶段制品
SHA保留。按ADR-0402先设计单样本checked算法和真实采样夹具，再实现并独立重验，
不将缓存、重试到相等、放宽容量保护或分支通过作为完整组合验收。
