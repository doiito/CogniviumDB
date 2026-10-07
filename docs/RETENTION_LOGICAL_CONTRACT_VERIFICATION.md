# Retention 逻辑合同下沉验证

后续集成：本报告保留原分支受测源码和当时边界；相关实现已随`39ab5add`合入主线，
新组合按[集成记录](INTEGRATION_0390_VERIFICATION.md)独立验收，下面旧成绩不移记。

- 日期：2026-10-07
- 设计先行：ADR-0389，`904341f0`；诊断边界补充 `b17b7659`
- 实现：`5d15a885`，独立分支 `feat/retention-runtime-spi`，未合入主线
- 状态：逻辑模型/source/batch 下沉专项通过；完整 mutable SPI、工厂和公开生命周期未完成

## 实际变化与未变化

四表 RetentionTable/Key/Record、Value、规范字节编码、prefix、逻辑 source/cursor/visitor 和
delta batch 从分页 crate 下沉到 retention-api。原分页模块仅转发同一 Rust 类型和 trait，
没有复制编码算法或建立新的持久兼容路径。Engine 的纯 source/delta 权威投影已实际改用 API。
分页 shape/profiler、delta store/lineage、runtime opener 仍在物理层，不能声称 Engine 已完全去耦。

规范大端整数、NUL 转义、record major=1、bool、字符串上限、错误码、page golden、
Catalog/WAL/制品身份和内存配额不变；没有新增依赖、heap 复制、unsafe 或 SIMD 分支。
共享 Reader 的 Debug 只报告长度与位置，不输出原始内容。新实现模块最大260行；
规范测试253行、跨crate合同106行，3000行门禁保持。

新增架构规则禁止逻辑 API 引用物理实现，禁止纯 Engine source/delta 投影反向依赖分页类型。
实际 `cargo tree -p cognivium-retention-api --edges normal` 复核未包含分页、树或外排 crate。

## 首轮失败与修正

原始证据 `target/verification/adr-0389/logical.xPM0eA/`：API12项、分页73项、跨crate2项通过；
严格Clippy于06:39:54 UTC退出101，共享 Reader 缺少 Debug。Engine和ARM64交叉未执行。
该错误不冒充功能反例。先提交脱敏诊断合同，再实现 Reader 的安全格式化和新增测试；
未添加 lint allow，也未降低严格检查。

## 修正后完整专项链

证据根 `target/verification/adr-0389/corrected.jAMkqB/`，06:41:50～06:50:26 UTC，退出0。
受测工作树为 `b17b7659` 加待提交实现；完整 tracked/untracked 源码清单、patch、成功 Cargo JSON、
命令和编译器记录保存，链末及提交前复核文件摘要不变，再提交为 `5d15a885`。

| 检查 | 结果 | 范围 |
|---|---|---|
| retention-api | 13通过 | 新增6项；四表固定hex、Unicode/NUL/极值、完整截断/尾字节、非法编码/布尔/版本和脱敏Debug |
| retention-paged | 73通过 | 原页/树/外排/overlay/发布/恢复与固定page digest不变 |
| 跨crate合同 | 2通过 | 新API与旧分页路径无转换同型；实际External profiler、cursor、visitor停止及原错误传播 |
| Engine retention相关 | 17通过，5.95 s | 磁盘权威投影、lineage重试、配置前置拒绝、真实runtime、WAL/checkpoint/reopen/backup及权限 |
| 全workspace/all-target/all-feature Clippy | 严格通过 | 不是完整workspace测试 |
| 固定GCC ARM64全目标/全特性交叉 | 通过 | 不是原生ARM64执行 |
| fmt/架构/正式文档/gate-tools | 通过 | 包含新增依赖方向规则和工具失败关闭自检 |

实际测试产物 SHA256：

- API：`f27fe28cfe0b2fe38d1a3048e2f827ec156a12b0055b1c071bf8d7d61c29ef25`
- 分页：`1734ef28dcc961d4fce3b557e1485202bd3b3cd123e56269b55d36a31e860120`
- 跨crate：`b825d3faf673c0da8df82eb473ad6a6ec9bb7395f5ffb113777043dc65b05787`
- Engine：`6efc39dc1f3b073db78e58dcd844de0b0b94087124037c37aae3f03999d63b3f`

Engine产物另以同选项的成功Cargo JSON于06:51:45 UTC复核，fresh=true、manifest/executable
均绑定当前工作树，实际路径与已执行17项测试一致。使用分支独立
`target/build-retention-0389.6njPHW`，没有复用主线编译产物。

Rust1.98.1、GCC `/usr/local/gcc-14.2.0` 及既定ARM64 musl交叉链；编译、测试与报告均在持久ext4，
容量保护保持8 GiB。主线另一源码的功能回归同时运行；本次仅为正确性/静态证据，没有性能采样。
共享Virtual Disk不能证明物理HDD，组件耗时不作延迟或吞吐承诺。

## 仍须继续实现和验证

后续状态（2026-10-07）：`ca62a535` 已交付受治理准备/lineage/mutable SPI及Engine追平与
提交同步接线，独立专项120项和静态/Clippy/交叉门禁通过，见[增量SPI验证](RETENTION_DELTA_SPI_VERIFICATION.md)。
下段为本逻辑迁移验收时的剩余清单；工厂及公开生命周期仍未完成，不将后续成绩归到 `5d15a885`。

规范准备/lineage共享内核、reservation所有权、算法中立mutable SPI和第二个独立算法、
retention-runtime工厂注册/分页adapter、候选opener及Engine接线仍按ADR-0387/0389继续。
随后还有公开代际控制、共享lease、历史父预算、失败代、HTTP/SDK/MCP和完整production profile。
本分支尚未合入；未执行完整新组合、production全目标/SDK/ABI/E2E或性能消融。
原生双架构/互换、物理HDD、RSS/P99、质量、安全和长稳全部保留，execution_ready=false。
