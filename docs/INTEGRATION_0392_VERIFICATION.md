# 固定 Retention 源与预算域修复集成计划及验收

- 日期：2026-10-07
- 状态：受测 b33c907b 的完整基础软件链于 2026-10-07 14:19:33 UTC 退出 0；不包括后续分支、显式真实模型专项或生产认证
- 主线输入：`5b276fc0`，含 ADR-0392 实现 `a9126e7c` 及 239 项专项证据
- 分支输入：`feat/retention-runtime-spi`，ADR-0391 实现 `88f91021` 及 138 项专项证据

## 1. 范围与顺序

先合并算法中立固定源与分页 profile adapter，再冻结实际 HEAD、源码摘要、实际构建产物。
ADR-0392 与 ADR-0391 分别触及预算装配和 source 捕获，不做语义替换；两者共同父池关系
必须在合并后的真实 Engine 四表发布/打开/追平及资源回归中验证。预检三方差异，使用
非快进合并保留先行设计与实现历史；追踪文档冲突逐条保留，不使用整树 ours/theirs。

不更改 Rust 1.98.1、GCC 14.2.0、原 ARM64 musl 链、编译 profile、测试期限、断言、
原内存上限或持久格式。用户 `.gitignore` 不编辑、不暂存，原摘要保持
`0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e`。

## 2. 新组合顺序链

1. 格式、架构/文件行数、正式文档、工具门禁、完整 workspace 严格 Clippy。
2. 完整 workspace/all-target/all-feature 编译和默认并发测试，含 Engine 资源/Retention
   回归及真实 660 场既有故障矩阵。任何失败保留，后续阶段不提前执行或标记通过。
3. 固定 GCC ARM64 全目标/全特性交叉，明确与原生执行区分。
4. production 全 workspace/全目标/全特性构建、五语言 SDK、C ABI（含 ASan/UBSan/LSan）、
   MCP 合同；SDK、八配置 daemon、MCP E2E。
5. 链末逐阶段和终态核验，更新本记录与需求追踪矩阵。

主线使用独占 `target/build-main-0388.zybuLj`，证据在新建
`target/verification/integration-0392/` 唯一目录，TMPDIR 位于同一持久盘。8 GiB 容量
保护保持，不删除缓存。运行期间包括文档在内不修改受测树，后续开发在独立工作树且
使用独立 target；没有性能采样与编译负载并行。

## 3. 证据边界与后续功能

旧 `1af82bb7` workspace 失败及 5279 B 反例保留；ADR-0392 专项通过不改写旧终态。
最近完整基础软件链仍绑定 `59457c3b`。ADR-0391 只完成固定源/融合 profile，统一 build
工厂、登记绑定、冻结执行、发布后真实重开、Ready 前恢复、共享 lease 和公开控制面未完成。

该整链不包括显式忽略的真实模型专项、新 policy 的真实配对性能或完整生产认证。
原生双架构/互换、物理 HDD、质量/RSS/P99、独立安全及 24h/7d/30d 长稳独立未关闭。

## 4. 合并与执行记录

共同祖先1af82bb7；经典三方只读预检后，以59e37fe5无冲突合并分支fd8a4cee。
用户.gitignore仍为唯一非文档dirty，摘要不变且未暂存。旧Engine profile.rs迁移为
capture模块，旧文件仍可从Git历史恢复，不删除用户数据或构建缓存。

新证据根为`target/verification/integration-0392/persistent.PufKFL/`，入口run-software.sh。
该入口绑定本次记录提交后的完整HEAD；阶段、命令、源码和真实产物摘要单独保存。
启动后包括文档在内冻结，只有实际终态后回填通过/失败；执行日志先于本静态记录更新。

## 5. 完整基础软件链终态

受测 HEAD 为 b33c907bc7f524a2987bc2f6e01560304dab13e9，12:28:10～14:19:33 UTC，
COMPLETE software-chain / TERMINAL exit=0。所有阶段顺序执行，逐阶段及链末源码摘要
复核通过；终态后再次核对 source-files.sha256。用户 .gitignore 摘要与原记录一致，未暂存。

| 检查 | 实际结果 |
|---|---|
| fmt / 架构 / 正式文档 / gate-tools / 全 workspace 严格 Clippy | 全部退出 0 |
| 完整 workspace/all-target/all-feature | 13:12:22 UTC 退出 0；主库 514 通过/5 忽略，77.74 秒 |
| 完整 soak 功能 | 99 通过/6 忽略，204.26 秒 |
| 既有 660 场进程故障矩阵 | 13 项通过，1108.66 秒；不是 24h/7d/30d 长稳 |
| 固定 GCC ARM64 全目标/全特性交叉 | 13:12:38 UTC 退出 0，不是原生执行 |
| production 全目标/全特性构建 | 14:09:49 UTC 退出 0 |
| 五语言 SDK / C ABI / MCP 合同 | 全部退出 0；ABI 包含 C11/C++17、shared/static、ASan/UBSan 和 LSan=1 |
| SDK E2E | 14:18:10 UTC 退出 0 |
| daemon 八配置 E2E | 全部退出 0，最后一组 14:19:32 UTC 完成 |
| MCP E2E | 14:19:33 UTC 退出 0 |

daemon 矩阵保留 auto/portable CRC、Raw/Zstandard/LZ4、受限页缓存及过滤/WAL 轮转配置；
没有降低规模、提高超时或修改内存上限。既有 1af82bb7 的 codec 会话域失败原样保留，
新结果证明本次修复与固定源组合通过，不将旧失败改写为成功。

实际产物清单由 Cargo JSON 解析，分别为 workspace-build-artifacts.sha256 与
production-artifacts.sha256；后续 ABI/SDK/E2E 使用各自的实际 Cargo 产物入口。
production 构建阶段记录的 daemon SHA256 为
`4f8515ef383e90a3811b1487926c773e30f3d6e501b400e689a6c1f6e46691c5`，MCP 为
`d765d76c6a7e2c94ce321b9553db87f3e43ce89bf26f8d0c74ce900de269f487`。

上述软件成绩不含分支 ADR-0393/0394 或尚在开发的 ADR-0395，不包含显式忽略的真实模型
专项、新 policy 的正式配对性能、原生双架构、物理 HDD、安全及长稳认证。完整生产目标
仍未完成，execution_ready=false。第 3 节的待验内容保留为启动时边界，本节提供终态。
