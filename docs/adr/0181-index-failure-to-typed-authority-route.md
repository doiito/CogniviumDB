# ADR-0181：索引故障后的固定快照 Typed Authority 路由

- 状态：Implemented；固定快照、分页 typed authority、失败分类和端到端回归已通过，物理 HDD 与双原生认证开放
- 日期：2026-09-15
- 前置：ADR-0170、0171、0176、0177、0179

## 问题

无关系的 Resource/Claim 查询在规划器选中索引后，如果索引查询返回可降级错误，当前执行器会直接扫描
Engine 内的完整 authority 集合。结果语义仍正确，但这条路径绕过已经实现的固定 storage snapshot、typed
统计剪枝、分页候选窗口、批量 point winner 和分层 I/O 收据。索引偶发故障因而会把本应有界的退化放大为
全量常驻状态扫描，也无法为磁盘权威迁移提供真实覆盖。

不能简单地在查询开始时同时执行索引和 typed scan：健康索引路径不应承担无用的 storage snapshot/I/O
成本，更不能用并发双读制造 HDD 随机队列。也不能在索引失败后使用新的数据库 head；二级路由必须绑定
编译时已经冻结的 query snapshot，并保持所有候选最终由 authority 重算。

## 决策

新增独立 `engine/query/route.rs` 负责无关系查询的三级路由：

1. 规划器选择索引时，先只执行索引路径；健康结果立即返回，不创建 typed scan。
2. 索引出现 `PlanInvalid`、`Unavailable`、普通 provider failure 或候选合同错误时，仍在相同 Engine
   state guard 下捕获固定 `LocalTypedSnapshot` 与 authority closure capability，然后释放 Engine/index
   锁并执行 ADR-0171 的分页 typed authority scan。
3. 只有 typed capability 明确缺失或其共享 metadata 内存准入暂时失败时，才回到固定 snapshot 的
   Engine authority scan。索引的首要 degradation code 保持不变，便于既有告警和客户端兼容。

索引 deadline 失败、typed deadline、候选/结果硬上限、格式、CRC、codec、identity 或 projector 错误
全部失败关闭，不得继续降级。typed 成功时，trace 必须同时显示索引 degradation reason、实际 authority
operator 与完整 `storage_typed_scan` 收据，禁止把二级扫描伪装成索引命中。

无索引计划继续直接准备 typed 路径；relationship、Evidence 以及已有专用关系执行器维持原路由。索引健康
路径不得产生 storage typed I/O 或 receipt。

## 模块与锁协议

- `engine/query/route.rs`：三级选择、锁释放/重新获取和 degradation 传播。
- `engine/query/authority_scan.rs`：无关系进程内 authority fallback；不再把实现堆在 `query.rs`。
- `engine/query/storage_typed.rs`：只负责 typed capability 的准备与执行，不根据“规划器是否选择索引”拒绝。
- `engine/query.rs`：解析、规划、trace 汇总和小型路由调用。

固定 snapshot 之后的 storage I/O 不持有 Engine state 或 index 锁。若 typed admission 失败后重新取得
Engine state，必须先验证其 head 不早于 query snapshot；较新的提交不改变历史 snapshot 语义。

## HDD、CRC、压缩与 SIMD 边界

本变更减少索引故障时的无界 authority 扫描，但不改变磁盘格式、CRC 多项式、页 codec 或默认 I/O 后端。
typed 路径继续复用 CRC-32/ISO-HDLC runtime dispatch、Raw/LZ4/Zstandard registry、分页候选窗口、批量
point read 和有界相邻 extent。健康索引与 typed 二级路径串行选择，单 HDD 不做投机并行。

只有目标物理 HDD 上相同 snapshot、cache 状态、queue depth 与故障注入的独立消融，才能决定是否加入
新的 SIMD kernel、Direct I/O 或 `io_uring` backend；本 ADR 不以共享虚拟盘结果启用这些技术。

## 验证门禁

1. 健康 exact/range/intersection 索引仍使用原 operator，typed receipt 为空。
2. 可降级索引错误后，typed receipt 非空、实际 operator 为 authority scan，结果逐字节等于完整 authority
   oracle，degradation code 保持索引错误。
3. 跨 tenant、更新、删除、type switch、历史 snapshot 与分页超过 256 candidates 不漏行或复活旧版本。
4. 索引 deadline 与 typed corruption/limit 失败关闭；只有 typed metadata admission 可继续 authority fallback。
5. 路由成功、错误及 unwind 后 query result、typed candidate/resolve、device permit 全部归零。
6. 全 workspace test、strict Clippy、architecture/formal、单文件 3,000 行和 E2E 通过。
7. 性能结论只接受持久文件系统报告；原生 ARM64 与独占物理 HDD cold/warm、QD 1/2/4、维护干扰仍是
   独立硬门禁。

## 非完成声明

本 ADR 只关闭无关系 Resource/Claim 的索引失败二级 typed 路由。relationship endpoint 的双侧 typed
候选、Evidence 路径、socket/TLS 缓冲、物理 HDD 和原生 ARM64 认证仍不由本变更宣称完成。
