# ADR-0197：图分析 v2 结果页、ResultSink 与查询路由

- 状态：Accepted（实现进行中）
- 日期：2026-09-16
- 关联：ADR-0191～0196

## 目标与文件职责

磁盘算法通过有界 `ResultSink` 顺序发射结果，不能先构造全量 `AnalyticsOutput`。`scores.bin` 保存 vertex score 与显式
similarity pair，`memberships.bin` 保存 vertex→community；两个文件即使没有对应 job 也写一个显式空 root。外层 page envelope、
CRC、压缩、footer 与 extent 服从 ADR-0192。

数据页必须只属于一个 `(job_id, tenant, row_kind)`，并按该 key 和 row ordinal 顺序写入。job/tenant 放在页 header 一次，不在每行
重复；root route 保存查询所需稳定字符串和物理 placement。构建期 route/root 受 `maximum_root_bytes` 限制，超过时资源失败，不能
打开时扫描全文件或建立隐式全量 map。

## Canonical 顺序与 fence

job ID、tenant 均为非空 UTF-8，最多 4,096 bytes；canonical 比较先比较 UTF-8 byte length，再比较 bytes。物理顺序为
`(job_id, tenant, row_kind, row_ordinal)`；同 key 的 row ordinal 从 0 或 tenant vertex span 起点严格连续，不允许缺口、重复或回退。

envelope 的 32-byte fence 不塞入可变字符串或碰撞 hash，而使用
`0x01 || logical_route_ordinal_be:u64 || row_ordinal_be:u32 || zero[19]`。logical route ordinal 在 canonical key 改变时递增，同 route
跨页保持不变；root 保存并验证 route ordinal、key 与 continuation。完整语义顺序由 decoded header/root 验证，粗 fence 只保证
物理页阶段单调。

## Score data payload

score data header 固定 48 bytes：

| Offset | Bytes | 字段 |
|---:|---:|---|
| 0 | 8 | magic `CGASCRD2` |
| 8 | 2 | logical version = 1 |
| 10 | 1 | row kind：1=vertex score，2=similarity |
| 11 | 1 | flags：bit0/bit1 为 route 前/后 continuation |
| 12 | 4 | record count |
| 16 | 4 | first row ordinal |
| 20 | 4 | last row ordinal |
| 24 | 8 | logical route ordinal |
| 32 | 2 | job ID bytes |
| 34 | 2 | tenant bytes |
| 36 | 2 | row width |
| 38 | 2 | header bytes（48 + job + tenant） |
| 40 | 8 | reserved zero |

header 后依次是 job bytes、tenant bytes和固定宽行。vertex score 行为 `vertex_ordinal:u32 + value:f64`，row ordinal 等于
vertex ordinal；similarity 行为 `pair_ordinal:u32 + left:u32 + right:u32 + value:f64`，row ordinal 等于 pair ordinal。整数和 IEEE-754
bit pattern 使用 little-endian；`-0.0` canonicalize 为 `+0.0`，NaN/±Inf 拒绝。vertex/left/right ordinal 都小于同 generation
vertex fence；similarity left/right 必须位于 route tenant span。

## Membership data payload

membership header 与 score header 相同布局，magic 为 `CGAMEMD2`，row kind 固定 1，row width 固定 8。每行为
`vertex_ordinal:u32 + community_ordinal:u32`；row ordinal 等于 vertex ordinal，两者必须位于同一 tenant span。WCC、Louvain、Leiden
社区代表使用该 tenant 内最小 global ordinal，保持确定性和跨架构一致。

## Root route

两个文件分别使用 `CGASCRR2` / `CGAMEMR2` root magic。固定 48-byte root header 保存 logical version、route count、record count、
vertex fence、job count、tenant-route count和 proof version。随后是 variable route entries：

`entry_bytes:u32, row_kind:u8, flags:u8, job_bytes:u16, tenant_bytes:u16, reserved:u16,
first_row:u32, last_row:u32, logical_route:u64, page_id:u64, offset:u64, span:u32, record_count:u32,
tenant_first:u32, tenant_last:u32, job bytes, tenant bytes`。固定部分为 60 bytes。tenant ordinal span 放在每条 route 中，
使 root-only open 后可在读取 data page 前建立可信边界；query 仍须与 `vertices.bin` 的 tenant route 交叉核对，不能把结果 root
当作身份 authority。

entry_bytes 精确覆盖固定部分和字符串；route 按 canonical key/row 连续，page id/offset/span 与物理 data pages 连续，continuation
只能在相同 key 内出现并必须闭合。同 `(job,tenant,kind)` 的 record count 与页和相等；root 总数与文件 header 一致。root query 用
canonical key 二分得到连续 page range，不扫描无关 job/tenant。

## ResultSink 与算法事务

公共 API 提供三种严格类型 sink 方法：`emit_score(job,tenant,ordinal,value)`、
`emit_similarity(job,tenant,pair_ordinal,left,right,value)`、`emit_membership(job,tenant,ordinal,community)`。实现必须先在内存验证下一行
canonical key/ordinal、tenant span、配置 job kind与总结果预算，再写 staging；错误后 sink poisoned，不得继续或发布部分结果。

每个 job/tenant 开始前声明预期 row count 和 ordinal span，完成时精确核对。算法完成只关闭自己的 staging source；六文件
finalizer 在 topology proof、全部 job completion、两个结果文件 full readback 和 checksum manifest 都成功后一次发布。

staging run 使用现有带页 CRC、记录 CRC、强摘要和固定 extent reader 的 external-run envelope。score 与 membership 使用不同
record kind；score key 为 `(job,tenant,row_kind,row_ordinal_be)`，membership key 为 `(job,tenant,1,vertex_ordinal_be)`，每个 field
仍按 length-first canonical 编码。因此 run writer 本身会拒绝跨 job/tenant/kind/ordinal 的顺序回退。value 保存 tenant span 和类型化
payload；浮点在进入 staging 前即拒绝非有限数并规范化负零，finalizer 解码后再次校验，不能信任 scratch。

## 查询与 HDD 性能

查询以 `(job_id, tenant, offset, limit)` 从 resident root 找 route，只读取覆盖窗口的连续 score/membership pages。vertex score 与
membership 收集所需 ordinal 后排序去重，调用 vertex batch range reader，每个 vertex page 只解压一次；community ordinal 与
vertex ordinal合并批量回填。similarity 行直接携带 left/right，同样批量解析稳定 ID。最终再次比较 identity tenant，mismatch 视为
制品损坏。

offset 是 tenant/job 结果序号而非字节位置；next offset 只在 root 声明仍有行时返回。页损坏、未知 job/kind、ordinal 越界、结果
预算或 deadline 超限均 fail-closed，不回退旧 generation。

## 门禁与可扩展性

golden/损坏测试覆盖两类 score、membership、空 root、`-0.0`、所有非有限数、长 key、跨页 continuation、key/ordinal 回退、
tenant 越界、root route 错绑、页/文件 CRC 与两遍来源漂移。集成测试把每种磁盘算法输出与内存 oracle 按 job/tenant/ordinal 对照，
查询跨 restart/page/extent 分页并验证稳定 next offset。

持久非 tmpfs 性能报告记录 result rows/page、root bytes、压缩率、route 页数、批量 vertex 去重率、logical/backend reads/bytes、
P50/P95/P99 与 RSS。score 数值计算可使用已验证的 SIMD kernel，但持久 f64 bits、排序和容差不依赖 CPU；x86_64/ARM64 必须互读
golden。`io_uring`/Direct I/O 仍由 artifact backend capability 控制，结果格式和 sink 不感知具体 I/O 实现。
