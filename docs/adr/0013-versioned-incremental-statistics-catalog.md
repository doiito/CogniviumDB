# ADR-0013：版本化增量统计目录

状态：Implemented v2

## 背景

现有 StatisticsProvider 虽然按 tenant/snapshot 产生正确隔离的统计，但 current-snapshot 查询会遍历 Claim、Resource 和 Evidence 全集。索引执行已经把权威复核降到少量候选后，这次规划扫描成为主要固定成本。把统计当作新的权威数据或单独异步写入，又会引入与 WAL 提交不一致的恢复状态。

## 决策

### 1. 独立、派生、版本化

新增独立 `statistics` 模块，提供与 Engine 对象无关的 `StatisticsCatalog`、`StatisticsDocument`、`StatisticsDomain` 和 replace mutation。目录只保存优化器需要的派生信息：

- tenant + domain 的 system-current 行数；
- tenant + domain + field + canonical value 的 exact frequency；
- Claim identity degree 的总数、distinct identity 数和 frequency；
- 与 durable commit sequence 相同的 watermark；
- 显式内存 schema version。

目录不是事实来源，不进入查询结果、ACL 或双时态判断。Engine 在应用同一 durable record 时同步执行 `before -> after` mutation，并在记录完整应用后推进 watermark。计数下溢、非连续 watermark、重复删除或非法 tenant 视为恢复/状态损坏。

### 2. 恢复与格式

不新增平行 WAL。正常提交、WAL replay 和 checkpoint record replay 继续经过同一 `apply_*` 路径，从 durable record 确定性重建目录；因此统计不会领先 durable head，也不需要双写协议。未来若把目录物化为 checkpoint sidecar，必须记录 schema version、head digest 和 checksum，不匹配时丢弃并重放，不能阻止权威库以 scan planner 打开。

### 3. 统计语义

首个版本统计 system-current 且未删除的 Resource、system-current 且查询可见状态的 Claim，以及已提交 Evidence。valid-time 区间仍由执行器权威复核；统计频率是目标 valid time 的估算上界，不是过滤证明。多谓词基数以各谓词 frequency 的最小值估算；无已知字段统计时回退 domain row count。平均 degree 由 identity frequency 计算，所有算术使用 checked/saturating 边界并接受零行。

字段值使用版本化 canonical JSON key，区分 string、number、bool、null、array 和 object；索引 access candidate 仍只接受其 provider 能无损编码的标量子集。

### 4. Planner 使用与安全回退

只有 `query.snapshot == catalog.watermark == durable head` 时走 O(predicate count) catalog 路径。历史 snapshot、watermark 不一致或目录不可用时使用现有 snapshot authority scan 生成统计；物理 trace 标记 `statistics_stale`，但不泄露 tenant 原始频率。对外 `estimated_rows`/`estimated_cost` 继续量化。

统计错误最多导致次优计划，不能改变结果。所有 index candidate、join、时态、tenant、policy 和 predicate 仍由权威执行器复核。若目录建议索引但运行时索引失效，继续执行 ADR-0012 的整批回退协议。

## 更新覆盖面

- Knowledge ingest：新增 Evidence；新增 current Claim；
- Claim transition：移除旧 current 可见 Claim，按新状态加入新版本；
- Resource upsert/delete：替换同 tenant/id 的 current 文档；
- 其他 management/integration record：只推进 watermark；
- recovery/checkpoint：与在线路径使用相同 mutation，不允许专用宽松逻辑。

## 被拒绝方案

- 每次 query 全扫描：规模增大后规划成本掩盖索引收益。
- 独立异步统计事务：会产生无法与目标 snapshot 证明一致的窗口。
- 把统计直接持久化进每条 durable record：扩大公共存储格式且复制可重建数据。
- 跨 tenant 全局 histogram：既影响选择质量，也扩大侧信道风险。
- 让统计跳过权威复核：把近似估算错误升级为数据错误。

## 验收门禁

- catalog 单测覆盖 add/replace/delete、canonical typed values、degree、underflow 和 watermark；
- 在线 catalog 与从 durable records 重放的 catalog digest 一致；
- current 查询统计不遍历权威集合，并与 scan oracle 对比允许的估算边界；
- Claim transition、Resource update/delete、跨 tenant 和 restart 后统计正确；
- stale/historical 路径回退扫描且查询结果不变；
- 10k exact access 基准报告 catalog 前后端到端 P50/P95/P99；
- 完整 clippy、workspace tests、架构检查与 HTTP E2E 通过。

## 后果

current-snapshot 规划成本从实体规模相关降为谓词数和候选 access path 数相关，并保持崩溃恢复单一事实来源。代价是所有影响 current 文档的状态转移都必须提供严格的 before/after mutation；增加新可查询字段时还需更新字段投影与统计 schema 测试。历史 system snapshot 仍使用 authority scan；current system snapshot 的精确 valid-time selectivity 已由 ADR-0022 的 typed endpoint 有序聚合实现。
