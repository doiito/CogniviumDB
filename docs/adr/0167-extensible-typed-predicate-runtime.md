# ADR-0167：可扩展类型化谓词运行时

- 状态：Implemented（独立 registry、scalar v1、扩展 dispatch 与 golden）；物理列批量执行和 MVCC 集成待完成
- 日期：2026-09-14
- 前置：ADR-0010、0014、0075、0165、0166

## 问题

typed pack v2 已能按 schema/field identity 选择性读取一列，但查询层仍缺少与存储、领域和具体索引实现解耦的谓词合同。如果比较逻辑直接写入 scanner 或 Engine，新增 interval、collation、空间或领域算法会不断修改核心分派；如果插件可绕过类型/预算验证，又会产生跨架构不一致、NULL 误判和 false negative。

谓词运行时必须只判断一个已经选定的 typed value，不拥有 MVCC winner、ACL、tenant、Claim 状态或 canonical fallback。列级算法返回的匹配结果只有在查询层完成 winner-first 合并和权威复核后才可成为最终结果。

## 决策

### 稳定合同

新增独立 `typed/predicate.rs`，公开：

- 非零 `(algorithm_id, version)` 的 `TypedPredicateAlgorithmKey`；ID 1 保留给内建 scalar v1，扩展 ID 从 1024 起；
- `TypedPredicateOperator`：`is_null`、`is_not_null`、`equal`、`less_than`、`less_or_equal`、`greater_than`、`greater_or_equal`、`between`、`prefix`；
- `TypedPredicateBound`：值与 inclusive 标志；
- `TypedPredicate`：algorithm key、value kind、operator、零到两个有界 typed operand；
- `TypedPredicateAlgorithm`：`Debug + Send + Sync`，声明 key/name/capability，并执行已经过公共验证的单值判断；
- `TypedPredicateRegistry`：有界、failure-atomic 注册、稳定 digest 和确定性 dispatch。

公共 constructor 根据 operator 固定 operand shape，拒绝 kind 不一致、超大字符串、反向/空区间和非法 prefix 类型。类型化值已从源头拒绝非有限 float，因此谓词层不重新引入 NaN/Infinity。字符串和 reference 比较使用原始 UTF-8 bytes 的 Rust `str` 全序；不隐式大小写折叠、Unicode normalization 或 locale collation。

### 内建 scalar v1

内建算法 ID 1/version 1：

- 所有 kind 支持 NULL 判断与 exact equality；
- signed/unsigned/finite-float/timestamp/UTF-8/reference 支持单边和双边全序范围；boolean 不支持范围；
- UTF-8 string 与 resource reference 支持 byte-prefix；
- SQL 风格 NULL 语义：NULL 仅匹配 `is_null`，非 NULL 仅匹配 `is_not_null`；其他 operator 对 NULL 返回 false。

算法 capability 先于 evaluate 检查。已注册算法对不支持的 kind/operator 返回稳定 `UNSUPPORTED_TYPED_PREDICATE`，不能把“不支持”伪装成 false。未知算法返回 `INCOMPATIBLE_FORMAT`，供 planner 选择权威 fallback；直接调用 registry 不自行解析 canonical payload。

### 扩展和安全边界

扩展算法 ID 必须不小于 1024，名称非空且有长度上限。重复 key、越界 registry 或无效 capability 注册不得改变 registry/digest。算法错误原样保留稳定 code；算法结果仍需由调用方与逐值 oracle、MVCC winner 和 authority gate 对拍。

registry digest 只绑定 key、稳定 name 和 capability 声明，不绑定进程地址或注册顺序。相同注册集合在 x86-64/ARM64 必须产生相同 digest 和逐值 trace。

## 模块与后续集成

- 本 ADR 实现 `typed/predicate.rs` 和 `ColumnCodecRegistry` 中独立 predicate registry 所有权；
- `typed/read.rs` 后续接受 predicate request，先读目录统计/字段 extent，再由 registry 对物理 ordinal 批量判断；
- `storage-delta` 后续只合并候选和 snapshot winner；
- `storage-local` 后续负责有界分页、deadline、fallback 物化与 source receipts；
- Engine 继续负责 ACL、tenant、双时态与领域状态复核。

本阶段不把算法 registry 与 pack 物理编码绑定，也不在 `format_v3.rs` 增加算法实现。每个文件继续低于 3,000 行。

## 验证门禁

1. 全 kind 的 exact/null；数值、时间、字符串/reference 的开闭范围与边界；prefix UTF-8/空前缀。
2. wrong kind、wrong operand count、反向/空区间、boolean range、numeric prefix、未知算法、重复注册和 registry 上限 fail closed。
3. 自定义扩展算法 dispatch、错误透传、注册失败前后 digest 完全相同。
4. 注册顺序无关 digest；portable x86-64/ARM64 golden 一致。
5. fuzz/property：内建结果逐项等于直接 authority value oracle；任何 future 统计剪枝不得产生 false negative。
6. 全 workspace test/clippy、架构/正式文档和 3,000 行门禁。

## 非完成声明

完成本 ADR 只表示谓词算法扩展面和 scalar kernel 可用，不表示 typed query 下推已经完成。统计目录、批量 bitmap/SIMD、字段页压缩、MVCC winner merge、LocalStorage API、Engine fallback 与 E2E/性能矩阵仍须分别设计和验证。
