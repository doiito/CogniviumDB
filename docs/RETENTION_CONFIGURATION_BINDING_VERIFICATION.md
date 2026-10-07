# Retention 静态配置绑定验证

- 日期：2026-10-07
- 先行设计：ADR-0393 `ef8df145`；构建布局补强 `c444f1d5`
- 实现：`8f1f15df`，原独立分支 `feat/retention-runtime-spi`；已随9d6eae04合入，新组合整链另验
- 状态：255 项专项及静态/严格 Clippy/ARM64 交叉通过；不是完整 build 或公开生命周期

## 1. 实际交付

登记与打开共用同一冻结注册表和父池，工厂扩展为 RetentionGenerationFactory，分页
adapter 为 PagedRetentionFactory。没有第二份 registry，也没有为未发布 API 保留旧名
兼容层。绑定先拒绝未知 provider、空/超 64 KiB options、零身份、非法 delta、过期和
父预算不足；adapter 返回值再通过原静态 open parser 验证 config/base/能力/格式/峰值。

BoundRetentionConfiguration 私有只读、不可 Clone，拥有元数据收费；registry 销毁后
该对象仍持有收费，最后 owner 释放归零。Debug 不输出 options/config 明文。新增
identity-free 分页选项支持最小输入 `{"version":1}`，嵌套严格解析、未知/重复字段拒绝；
四表与 verification 统一注入服务器 generation/head。codec 复用已有注册表。

原规范 config wire/golden 未改。字段顺序/空白/显式默认不改变 config identity；服务器
generation/head 改变则摘要改变。新增文件最多 231 行，没有向 engine.rs 堆入算法。

## 2. 反例与修复

首轮仅验证 open-plan 时，新默认 65536 页对应的最坏 locator 计划为 4,301,783,296 B，
超过初稿选项的 1 GiB 上限；显式不足的 locator 声明也能登记。先补设计和两个反例：

- `static_default_layout_is_buildable_with_the_existing_generation_planner` 在旧代码因
  PAGED_RETENTION_SCRATCH_LIMIT 失败。
- `static_unbuildable_locator_limits_are_rejected_during_binding` 在旧代码因错误接受 256 B
  locator 上限失败。

随后 binder 复用原纯 generation planner，校验构建算术、encoder 与 locator 布局。
新默认 locator 允许上限改为 8 GiB；实际计划仍精确为 4,301,783,296 B，不立即分配磁盘，
不改变数据库、codec 或设备配额，不降低最大页数。不能据此宣称构建 I/O/性能已通过。

## 3. 终态与产物证据

持久证据根 `target/verification/adr-0393/`：

- `checked.Srmt2c/`：首轮合同、严格 Clippy、Engine、交叉和工具链在 12:44:11 UTC
  退出 0；不含后加静态布局反例，不能证明完整构建可用。
- `static-negative.E1qDod/`：两个新增反例于 12:46:25 UTC 确定性失败，exit=101，日志保留。
- `final.iNErAC/`：修复后 12:48:03～12:50:27 UTC，COMPLETE / TERMINAL exit=0。
  受测 c444f1d5 加记录的完整 patch；源码和实际 Cargo JSON 产物摘要于提交前复核，
  随后实现提交为 8f1f15df。

| 检查 | 结果 |
|---|---|
| common / page-codec | 65 / 21 通过；另 3 项 common 和 2 项 benchmark 显式忽略 |
| retention-api / retention-paged / 跨 crate / runtime | 21 / 90 / 2 / 12 通过 |
| Engine Retention / resource-governor | 22 / 22 通过，5.77 / 2.23 秒 |
| 全 workspace/all-target/all-feature 严格 Clippy | 通过 |
| 固定 GCC ARM64 全目标/全特性交叉 | 通过，不是原生 ARM64 执行 |
| fmt / 架构 / 正式文档 / gate-tools | 通过 |

共 255 项通过，包含原打开反例、固定源、实际四表发布/追平、codec 会话归零及旧配置
golden 回归。新绑定测试覆盖 ID/generation/config/digest/能力/格式/base/父池漂移、
前置低内存/过期不调用 adapter、错误原样传播、最后 owner 释放、全部三个内建 codec。
实际 Engine 测试产物 SHA256：
`e279ad94c53dada3a5951f320d1faed986e8d05dc21efd9cdd257ec116230980`。
完整摘要见该证据目录 artifacts.sha256 / engine-artifacts.sha256。

Rust 1.98.1、GCC 14.2.0、原 ARM64 musl 链、分支专属 target、持久 ext4/TMPDIR 和
8 GiB 容量保护不变；未动主线受测树或用户 .gitignore。

## 4. 未完成边界

本节保留 8f1f15df 当时的边界；后续 ADR-0394 已在同分支实现内部 build factory、冻结
执行和最终重开，见[构建工厂验证](RETENTION_BUILD_FACTORY_VERIFICATION.md)，尚未合入主线。

当前绑定入口属于内部 runtime SPI，公开 register/build、Catalog 历史内存所有权、统一
build factory/冻结计划、跨阶段累计预算、最终 range 重开、Ready 前恢复及共享 lease
仍未实现，不添加空成功控制入口。HTTP/SDK/MCP 的 Retention 生命周期接线随其后完成。
主线 b33c907b 的完整软件链独立运行，已观察主库 514 项通过/5 忽略；不以本分支专项
替代该链或将其未来成绩移记新源码。真实模型、新 policy 性能、原生双架构、物理 HDD、
RSS/P99/安全/长稳仍开放，execution_ready=false。
