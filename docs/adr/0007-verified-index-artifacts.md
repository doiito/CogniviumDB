# ADR-0007：索引 artifact 必须可验证并与 generation 原子绑定

状态：Accepted

## 决策

持久索引通过 byte-oriented ArtifactStore 发布不可变 generation。Catalog 只保存 descriptor、manifest digest、水位和验证报告；启动和激活前都必须由对应 provider 重新打开并校验 artifact。缺失、损坏、格式不兼容或水位异常时 quarantine，并走权威重建或精确 fallback。

全文 Analyzer 和向量算法作为子 SPI 注册，公共查询只表达能力、metric、过滤、召回和预算，不携带具体实现参数。近似向量 generation 必须通过精确 oracle Recall 门禁才能进入 ready。

## 理由

仅持久化 catalog 状态而在启动时无条件重建，会让大数据恢复时间不可控；直接信任磁盘文件又会把损坏索引变成错误答案。不可变 artifact、强 hash、watermark 和 provider verify 把快速恢复与正确性统一在同一生命周期中。

## 后果

索引构建需要临时与最终 generation 的双份磁盘预算，升级需要维护格式读取兼容，回收必须等待 reader/snapshot/backup lease。任何不能满足 open/verify 契约的 provider 只能作为内存或 exact fallback，不能宣称持久生产索引。
