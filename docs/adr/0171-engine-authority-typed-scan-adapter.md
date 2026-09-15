# ADR-0171：Engine 文件权威 typed scan 适配器

- 状态：Accepted
- 日期：2026-09-15
- 前置：ADR-0114、0158、0160、0165～0170

## 问题

ADR-0170 已能在固定 LocalStorage snapshot 上生成 MVCC 安全、由当前 projector/predicate 复算的 authority rows，但 Engine 查询仍从进程内历史集合执行最终 scan。直接把 storage rows 当业务结果同样不安全：Engine 仍需验证物理 ResourceID 与领域 identity、tenant、system/valid time、历史 closure、全部查询谓词、ACL 和投影；查询若在持有 Engine state 锁时执行 HDD I/O，还会把磁盘尾延迟扩大为全局读写阻塞。

## 决策

### 适配边界与锁协议

新增独立 `engine/query/storage_typed.rs`，不把实现堆回 `engine.rs` 或 `query.rs`。Database 在 state 锁内只完成解析、绑定、统计和物理计划，并捕获以下不可变 capability：

1. 查询 snapshot/head 与 LocalStorage typed snapshot；
2. authority typed schema selection 和规范 predicate；
3. index handle、执行限制及最终领域过滤所需的不可变输入。

随后释放 Engine state/index 锁，再执行 storage I/O。若仍需进程内 authority 回退，重新取得 state 读锁并核对其 head 不早于固定 snapshot；新提交不得改变历史 snapshot 语义。禁止跨锁持有 `LazyPhysicalRow`、storage memory permit 或 device permit。

### 首个可证明候选

首版对无 relationship 的 Resource/Claim scan 使用各自 schema 的 `tenant` 字段等值谓词作为完整候选入口。这样不需要把任意 Cypher 表达式错误地下推，又能在 proof-matched Base/Run 上排除其他 tenant；旧/不匹配 source 仍由 ADR-0170 全 ID 补集保证完整性。后续只在字段、值类型、null/range/prefix 语义与 binder 完全同构时下推额外谓词，并以成本模型决定；下推永远只是候选缩减。

storage row 必须通过现有 authority envelope decoder：检查 envelope version、type URL、schema version、commit sequence、canonical physical key、对象 tenant/id/system interval，并对历史对象读取固定 observed-head closure。之后执行 valid-time、deleted/status、全部 BoundPredicate、projection/order/skip/limit 和领域策略。任何 identity/CRC/codec/projector 损坏失败关闭，不能回退到可能掩盖损坏的内存副本。

### 回退与预算

仅以下情形可在未发生 storage payload 损坏时退回现有 authority scan：物理计划不适用、typed schema/predicate capability 明确缺失、共享 acceleration admission 暂不可用。`DEADLINE_EXCEEDED`、候选/scan/result 硬上限、格式/identity/CRC/codec 错误不得通过回退绕过。回退原因进入 query trace。

请求预算由外层查询上限导出，但区分 physical versions、unique IDs、authority winners 与最终业务 scan rows。候选和结果上限不能用 `LIMIT` 代替，因为过滤前基数可能更大。所有加法/乘法 checked；返回 typed result 的内存 permit 在领域解码完成前保持，领域结果继续受既有 scan/sort/result 门禁。

### HDD 与收据

Engine trace 合并 storage receipt，至少公开 eligible/unavailable source、statistics/value/header、physical/unique/winner/matched、fallback、payload、source/backend/device 和 admitted/retained memory。逻辑 candidate 数不能冒充 leaf I/O。HDD 默认仍使用同文件 offset 聚类、浅队列与有界 point batch；Engine 不并发扇出不同文件来制造深随机队列。

CRC-32/ISO-HDLC、压缩与 projector kernel 继续使用运行时 dispatch 和 portable authority。x86-64/ARM64 SIMD 只优化同一规范结果；异步 I/O 后端必须遵守相同 deadline、取消、预算和收据合同并以真实持久介质 A/B 后才能默认启用。

## 模块与验证

- `engine/query/storage_typed.rs`：plan eligibility、tenant selection/request、receipt adapter 和查询执行编排。
- `engine/authority/read.rs`：复用且收紧 authority row decode/closure，不复制领域格式逻辑。
- `engine/query.rs`：只增加小型路由点；原 scan 保持明确回退。
- `engine/query_tests.rs` 与进程 E2E：新旧 Manifest 混合、更新/删除/type switch、跨 tenant、historical closure、valid time、全部谓词、排序/分页、损坏失败关闭、admission 回退与 deadline。

硬门禁包括全 workspace test/Clippy、formal/architecture、单文件 3,000 行、真实 HDD cold/warm 至少 30 对交替样本，以及原生 x86-64/ARM64 同语义测试。tmpfs、WSL 虚拟旋转盘或交叉编译不能关闭物理门禁。

## 已实现切片

无 relationship 且物理计划未选择其他 access path 的 Resource/Claim authority scan 已接入本适配器。Engine 在锁内完成 compile/statistics/plan并捕获固定的对象快照、closure快照和typed snapshot，随后释放state与index锁再执行候选/point/payload I/O；字段selection由snapshot自己的registry生成，物理候选上界和候选collector真实布局也由storage capability提供，不在Engine复制digest或结构尺寸。

适配器只下推tenant等值候选，storage返回的每行仍通过统一authority envelope/canonical key解码及历史closure验证，再执行valid/system time、deleted/status、全部BoundPredicate、投影、稳定排序、SKIP/LIMIT和COUNT。成功trace分开报告typed statistics/value/header、物理/补集/唯一/winner、payload、投影器与admitted/retained内存，并区分candidate、authority和closure的resident/source/backend证据；delta resident命中也进入请求级observer。只有`STORAGE_METADATA_MEMORY`预准入竞争允许从头回退，其他typed limit、deadline、格式、identity、CRC及codec错误失败关闭。

## 非完成声明

当前实现仍只覆盖无relationship且没有其他access path的Resource/Claim scan；index执行失败后的二级typed路由、分页continuation、失败路径partial receipt、独立进程E2E与大基数/大payload门禁仍开放。验证证据见[Engine Typed Authority Scan验证记录](../ENGINE_TYPED_SCAN_VERIFICATION.md)。物理HDD cold/warm 30对与原生x86-64/ARM64认证没有在本切片执行，不能由功能测试或交叉编译替代。
