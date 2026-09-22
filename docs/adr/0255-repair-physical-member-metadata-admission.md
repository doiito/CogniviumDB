# ADR-0255：repair 物理成员冻结的逐操作元数据准入

- 状态：物理成员冻结逐操作准入已实现；完整 repair 资源认证仍为 Partial
- 日期：2026-09-22
- 关联：ADR-0238、0241、0243、0247、0254

## 1. 问题和边界

Engine 在 repair 候选核心证明中复用物理备份计划，并以
`freeze_generation_member` 冻结每个数据库文件。该函数目前将路径
`symlink_metadata`、只读 `File::open` 和 fd `metadata` 三次可阻塞操作合并为
一个元数据准入。这使少一预算与单次 deadline 无法覆盖成员冻结的完整过程。

本变更不改动 provider 权威文件集、文件长度与 inode 对拍、payload 摘要或
generation 格式；只让同一个 operation-local governor 分别准入上述三次操作。
其他备份计划来源枚举、直接元数据访问和 Engine 全局内存仍是独立开放门禁，
不得据此签发完整 repair 语义资源收据。

## 2. 设计与失败语义

先准入并读取路径元数据，验证真实普通文件和可选的 provider 长度。随后独立准入
只读打开，再独立准入 fd 元数据；最后比较长度以及 Unix `dev/inode`。每次调用
前均经过同一 observer 的额度/deadline 检查；额度不足时不得执行下一次系统调用。
只读 fd 的生命周期只在函数内，任何失败通过 RAII 关闭；无写入或清理动作。
保持原有 `replication_error` 映射和上层稳定错误合同。

## 3. 验证

在项目持久测试路径构造真实普通文件，配额 3 成功、配额 2 在 fd 元数据前
拒绝，收据精确等于额度、文件字节不变；错误长度、符号链接仍失败关闭。
定向测试、全工作区全目标/全特性回归、Clippy 与架构/文档门禁均通过。
物理 HDD cold/mixed
性能与 x86-64/ARM64 原生互换不由该测试替代。
