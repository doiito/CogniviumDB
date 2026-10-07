# Retention 与 codec 会话预算分域验证

- 日期：2026-10-07
- 先行设计：ADR-0392 `d0fb63d1`
- 实现：`a9126e7c`；主线，尚未纳入 ADR-0391 固定源分支
- 状态：专项通过，修复后完整软件链待重验；不是生产认证

## 1. 原失败与修复

主线 `1af82bb7` 的完整 workspace 在 11:19:46 UTC 退出 101，主库 510 通过、
1 失败、5 忽略。Retention 注册表与工厂的 5279 B 常驻费被装配到 codec 会话子池，
使 checkpoint/reopen 的会话 used=0 断言失败。原证据保留于
`target/verification/integration-0390/persistent.SfupiB/`，后续阶段未执行。

修复沿实际父账户链验证收费关系；prepaid sponsorship 不伪装成新增 reservation 的父链。
Engine 把 Retention 常驻、增量和工作内存装配到数据库 retained 总池；codec 会话仍使用
原专属子池，受原会话上限及数据库/进程总上限约束。provider/build/scrub 三类资源均拒绝
兄弟池、独立同额池，原 exact-account API 保留。不增加配额，不改变持久格式或放宽断言。

## 2. 专项证据

`target/verification/adr-0392/checked.zSGcuP/` 在 11:30:39～11:35:36 UTC 顺序执行，
终态 COMPLETE / exit=0。受测为 d0fb63d1 加完整记录的本地 patch，随后实现提交为
a9126e7c。提交前复核 tracked/untracked 文件和实际 Cargo JSON 可执行 SHA256 全部匹配。

| 检查 | 结果 |
|---|---|
| common / page-codec | 65 / 21 通过；common 3 项性能测试显式忽略 |
| retention-api / retention-paged / 跨 crate 合同 / runtime | 20 / 81 / 2 / 9 通过 |
| Engine Retention / resource-governor | 19 / 22 通过，4.64 / 2.18 秒 |
| 全 workspace/all-target/all-feature 严格 Clippy | 通过 |
| 固定 GCC ARM64 全目标/全特性交叉 | 通过，不是原生 ARM64 执行 |
| fmt / 架构 / 正式文档 / gate-tools | 通过 |

共 239 项测试通过；另两个 benchmark 目标各 1 项显式忽略。覆盖实际 reserve 计数、
子池与父池竞争失败回滚、prepaid 边界、最后 owner 释放、同父兄弟拒绝、codec 原 cap。
原 Engine checkpoint/reopen 会话归零断言保留，并新增启动时会话归零、常驻总池非零及
数据库销毁后总池归零检查。专项没有执行整个 workspace 或故障矩阵。

实际 Engine 测试二进制 SHA256：
`b05091a981254fd5af7169506357a7eba028b5075010398854b88a8d560084f6`。
组件和 Engine 完整产物清单分别为 `artifacts.sha256`、`engine-artifacts.sha256`。
Rust 1.98.1、GCC 14.2.0、原 ARM64 musl 链、主线专属 target、持久 ext4/TMPDIR、
8 GiB 容量保护不变。用户 `.gitignore` 未修改或提交。

## 3. 仍需验证

修复后的完整 workspace、production、SDK/ABI/MCP 合同及 E2E 必须重跑；不能将旧
59457c3b 整链、ADR-0390 分支专项或本次 239 项移记为新组合通过。ADR-0391 独立分支
的固定源尚未合入，须按集成计划合并后冻结源码重验。真实模型、新 policy 配对性能、
原生双架构、物理 HDD、RSS/P99、独立安全和长稳仍开放，execution_ready=false。
