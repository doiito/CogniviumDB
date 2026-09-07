# ADR-0012：Provider-neutral 查询索引访问路径

状态：Accepted（实现待本 ADR 合入后开始）

## 背景

查询层已经把 logical plan、physical plan、tenant/snapshot 统计和 join 算法分离，但单节点查询仍只执行权威全扫描。Engine 已维护同步标量索引；若 Planner 直接依赖具体 provider，新增算法会迫使 query crate、语法和执行器同时修改。若索引候选未经权威复核，陈旧水位、错误 tenant 或不完整候选又可能改变结果语义。

## 决策

### 1. 算法无关的候选与选择结果

query crate 定义稳定的 `AccessMethod`、`AccessPathCandidate` 和 `SelectedAccessPath`：候选只表达实体域、alias、predicate ordinal、能力、量化基数、估算成本和水位，不包含 provider 对象或算法配置。`StatisticsProvider` 提供已按稳定键排序的候选；`PhysicalPlanner` 以固定成本版本和稳定 tie-break 在 authority scan 与候选中选择，并把选择绑定进 physical digest。

Engine 组合根负责把已注册 index 的 descriptor/capability/watermark 翻译为候选。query crate 不依赖 index API；新标量、bitmap、hash、列式或远端实现只要声明相同能力即可参与规划。

### 2. 首个纵向切片

首个实现只为无关系的 `Resource` 查询提供 `ExactLookup`：

- 目标 snapshot 必须等于当前 durable head；
- descriptor domain 必须是 Resource，且显式声明 Exact 能力；
- delta watermark 必须覆盖目标 snapshot；
- predicate 必须位于主 alias，字段必须存在于已索引的规范字段集合，值可无损编码为标量 key；
- `id`、version/system 字段、null、对象和数组不伪装成可索引标量；
- 多谓词查询可选一个估算成本最低的驱动谓词，其余谓词全部后过滤。

Range、Prefix、Temporal、关系右侧 seek、候选交并和 Claim access path 通过新增 `AccessMethod`/candidate 扩展，不改变 parser 或权威复核协议。

### 3. 完整性、预算与降级

索引始终只是候选加速器。执行器对每个 candidate ID 回到固定 State snapshot，重新检查 tenant、system time、valid time、deleted、全部 predicate 和输出投影。索引不得声称已完成 ACL 或时态证明。

稳定排序、SKIP、LIMIT 和 COUNT 在权威复核之后执行。为了保持完整性，初版 ExactLookup 必须取得该 key 的完整候选集合；候选数超过 scan/candidate 预算、索引报错、水位变化、domain/snapshot 不匹配时，丢弃候选并执行 authority scan。若回退扫描也超预算则返回稳定错误，不返回部分结果。

执行 trace 同时记录 planned access operator、actual access operator、候选数以及受控 degradation reason。对外成本和基数仍按桶量化；provider 内部标识、tenant 总量和原始选择性不进入响应。

### 4. 一致性与租约

Database 在计划阶段 clone 当前 `Arc<dyn MutableIndex>`，该 handle 是本次查询的 reader lease。State 读锁固定 durable head，避免提交在候选查询与权威复核间推进。generation 切换不影响已取得的 handle；回收必须继续遵守现有 lease 规则。

## 被拒绝方案

- 在 parser 中识别具体索引名称：破坏语义层与物理层边界。
- 直接信任 index 的过滤结果：无法证明 tenant、双时态和删除语义。
- 候选超预算后截断并继续：会破坏 COUNT、排序和分页完整性。
- 对历史 snapshot 使用 current-only index：删除或更新后的候选不完整。
- 由客户端提供 provider hint：扩大公共兼容面并可能绕开安全回退。

## 验收门禁

- Planner 单测覆盖能力/水位/成本/tie-break 和 digest 稳定性；
- exact seek 与 authority scan 对 string/number/bool、多谓词、时态、排序、分页和 COUNT 做 oracle 差分；
- 跨 tenant 污染 candidate 不能进入结果；
- stale、provider error、候选预算耗尽均正确回退并在 trace 标记；
- HTTP E2E 验证 physical/actual operator 与 restart 后行为；
- 10k 高/低选择性基线同时报告端到端延迟、权威扫描行数和候选数。

## 后果

该协议允许独立扩展索引算法，同时保持查询结果由权威状态决定。代价是 Engine 需要维护 provider capability 到公共 access method 的适配，并为每种新访问路径提供完整性证明、差分测试与降级测试；初版统计仍有扫描成本，后续需以版本化统计目录替代热路径全量统计。
