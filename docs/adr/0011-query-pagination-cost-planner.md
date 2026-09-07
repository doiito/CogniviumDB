# ADR-0011：统一结果终结与可注入成本物理规划

状态：Accepted

## 背景

关系和路径执行器若在排序前按 `LIMIT` 截断，会返回语义错误的 Top-K。把统计读取或具体索引判断塞入 parser，又会破坏查询内核的可复用性，并使新算法必须修改语法层。

## 决策

所有执行器产出带稳定内部键的候选行，由统一终结器执行 aggregate、受预算排序、SKIP 和 LIMIT。排序只允许已投影 typed 字段，采用版本化固定全序。

查询 crate 定义 StatisticsProvider 与 PhysicalPlanner SPI。逻辑计划保持语义，物理计划独立绑定统计 snapshot、水位、成本版本和算法选择。Engine 提供 tenant/snapshot-scoped 统计并真实按物理算子分派；trace 只暴露量化统计。

## 后果

新增排序、join 或访问算法不会改变 parser 的安全边界。代价是执行器必须统一候选行协议，并维护物理计划与 oracle 差分测试；任何过预算排序或陈旧统计都必须 fail-closed 或回退 authority scan，不能返回近似分页结果。
