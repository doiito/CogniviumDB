# Retention 构建工厂与发布后验证记录

- 日期：2026-10-07
- 先行设计：ADR-0394 `0fea1be0`；空代际 `a867e310`；可信回调和所有权边界 `2cf066ae`
- 实现：`3d3a6fd2`；工具观察器修复先设计 `8be7e496`、再实现 `b56b345f`
- 状态：内部真实构建路径及 302 项专项通过；已随9d6eae04合入，新组合整链另验；未开放完整生命周期

## 1. 实际交付

GenerationFactory 统一 prepare_build、冻结计划、父预算与固定源身份复核。中立 runtime
只解释逻辑计划/证明；分页 adapter 复用原四表 profile、External Sort、workspace producer
和私有收据。Store 仍负责 staging、无覆盖安装及耐久发布，没有复制发布实现或新建临时根。
Engine composition 注入既有迁移 ScratchRoot；修改排序策略的副本，不改变迁移原策略。

发布返回值必须匹配完整 seed、workspace 峰值、文件数/字节、四表 source shape 和原
publication digest。随后从最终 namespace 真正 range 重开并 FullArtifact，才构造具有
私有字段的 VerifiedRetentionBuild。最终 Manifest 的 schema/policy 也与冻结 seed 比较。
准备阶段拥有固定 source，外部 owner 释放不会解除 pin；最终验证完成才释放 source。

staging scrub 与 final open 共用 SharedResourceBudget，Clone 共享余额；不各建一份
额度。已支出不因错误退回；过期、低内存、锁忙、poison、可观察的余额增加/期限延长均
失败关闭，元数据由父池收费。其同步回调限于可信原生算法，不是恶意插件沙箱；借用值
不得被替换或克隆进行独立工作。不得将出口净额检查描述为完整防篡改机制。

合法空四表仍有八个非空文件头，只是零数据页。runtime 与 Catalog 共用 is_publishable
谓词：FullArtifact、正校验字节；零页必须同时零 artifact/dependency。真实 header/hash/
结构/关系验证不省略；非空零页、零字节和非完整证明继续拒绝。原规范 wire/golden 不变。

## 2. 真实边界测试

- 真实四表 prepare → publish → final range-open，随后 Engine 原 catch-up/install/reuse。
- 空源实际发布与最终读取，Catalog 接受合法空 Ready；没有伪造一页或跳过 I/O。
- staging 花完原校验额度后 final open 拒绝；证明两阶段不能获得两份额度。
- 冻结计划、producer 计划、normalized authority、staging digest、发布及最终 seed 篡改拒绝。
- 发布失败或最终打开失败不返回候选；已发布制品保留，不删除可能存在耐久引用的目录。
- source pin、最后 owner 内存归零、准备后父池竞争、源扫描前的低上限/过期/错误 seed/父池拒绝。
- open-only 工厂在源扫描前返回 RETENTION_BUILD_UNAVAILABLE，仍能重开真实制品并完整验证。

未使用第二个假持久算法证明实现，故障装饰器包裹真实分页工厂和 LocalArtifactStore。
生产算法仍为 Rust；Python 变更仅涉及验收进程观察器。

## 3. 原失败与最终证据

持久证据根为 `target/verification/adr-0394/`，各目录记录 HEAD、完整 patch、tracked/
untracked 源摘要、原命令、实际 Cargo JSON 产物及独立终态，不覆盖旧日志：

| 目录 | 实际终态与范围 |
|---|---|
| compile.17q7OS | 13:24:20 UTC 退出 101；组件通过，严格 Clippy 发现两个迁移后未用测试导入 |
| empty-negative.xzca7T | 13:30:15 UTC 退出 101；修复前真实空发布和 Catalog 两个反例均拒绝合法空代 |
| checked.eTKbqX | 13:46:30 UTC 退出 0；300 项及全部专项门禁通过，不含后补两个所有权边界测试 |
| final.5nA6c8 | 13:54:38 UTC 退出 1；302 项、严格 Clippy、ARM64 交叉均通过，工具自检出现 procfs 退出竞态 |
| proc-negative.ib2P1O | 13:57:54 UTC 退出 1；确定性 ESRCH 反例复现原测试观察器缺陷 |
| verified.2dngDC | 13:59:26～14:00:14 UTC；COMPLETE / TERMINAL exit=0，修复后的完整专项链通过 |

工具修复只把 ENOENT/ESRCH 视为已消失，EACCES/EPERM/EIO 仍抛错；原等待期限、leader
回收、后代停止和无关进程存活断言不变。容量保护生产逻辑没有改动，18 项对应测试通过。

最终受测为 `8be7e496` 加记录的完整 patch，随后分别提交实现与工具修复。提交前源码与
实际产物 SHA256 逐项复核通过；不是仅检查文件时间或 Cargo 返回值。

| 检查 | 结果 |
|---|---|
| common / page-codec | 69 / 21 通过；3 项 common 和两个 benchmark 各 1 项显式忽略 |
| retention-api / catalog / paged / 跨 crate / runtime | 21 / 33 / 100 / 2 / 12 通过 |
| Engine Retention / resource-governor | 22 / 22 通过，4.34 / 1.81 秒 |
| 全 workspace/all-target/all-feature 严格 Clippy | 通过 |
| 固定 GCC ARM64 全目标/全特性交叉 | 通过，不是原生 ARM64 执行 |
| fmt / 架构 / 正式文档 / gate-tools | 通过 |

共 302 项 Rust 专项通过；完整 Cargo 产物清单见 artifacts.sha256、engine-artifacts.sha256。
Engine 测试产物 SHA256：
`61cb97dd00c1c3a95a6f9ca14b980135b9049a2d22aa2961f764831b41edc687`。
Rust 1.98.1、GCC 14.2.0、原 ARM64 musl 链、分支专属 target、持久 ext4/TMPDIR 和
8 GiB 容量保护不变。新增最长文件 456 行，engine.rs 为 1458 行；没有堆入构建算法。

## 4. 未关闭范围与后续顺序

1. 本次共享账本只覆盖 scrub/open 校验；source 物理读取、External Sort 与构建写入仍需
   同一次操作的累计 I/O/工作治理。已有 device/scratch 上限和期限不是完整跨阶段额度。
2. 公开 register/build、Ready WAL 提交、发布后 Ready 前崩溃恢复、Ready/Retired 候选打开、
   常驻 Catalog 历史预算、共享 artifact lease 与回收仍未完成，不能开放空成功 API。
3. 以上闭合后接通 Rust/HTTP/Python/TypeScript/MCP 全生命周期及故障、并发和 E2E 验收。
4. 分支合入后须重新冻结组合，执行完整软件链；本报告不是全 workspace 测试或生产认证。

主线 b33c907b 的独立整链已在 13:12:22/13:12:38 UTC 完成 workspace/ARM64 交叉，
production 阶段仍未记录终态。主线受测树保持冻结，本分支成绩不移记过去或未来组合。
真实模型、新 policy 配对性能、原生双架构/互换、物理 HDD、RSS/P99、独立安全及长稳
仍开放，production-complete 的 execution_ready=false。持久虚拟盘功能测试不证明 HDD 性能。
