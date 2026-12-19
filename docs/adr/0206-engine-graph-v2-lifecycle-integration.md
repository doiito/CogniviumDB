# ADR-0206：Graph Analytics V2 Engine 生命周期接入

- 状态：Accepted（已实现）
- 日期：2026-09-16
- 关联：ADR-0083、0190、0191、0200～0205

## 问题

Graph Analytics V2 已具备受治理 External 构建、六文件原子发布、verified range-open、查询和FullArtifact scrub，但Engine
注册表、逻辑索引白名单和代际恢复仍只接受V1 provider。组件可构建不等于用户能通过正式管理API build/activate，也不能证明
restart、backup/restore、stale/rebuild和quarantine使用V2。因此ADR-0191定义的Engine生命周期尚未闭环。

V1配置把`source_generation`放在根对象；V2为保持external/layout模块边界，把它放在`analytics`子对象。若Engine继续无条件
修改根对象，V2的严格`deny_unknown_fields`会正确拒绝请求。该source identity必须由Engine从当前Claim图代际覆盖调用方输入，不能
由客户端伪造。

## 决策

1. Engine在独立graph-analytics集成模块同时注册`builtin.graph.analytics` V1 eager provider和
   `builtin.graph.analytics.paged` V2 verified-range provider；逻辑ID均严格限定为`claim-graph-analytics`与Node domain。
2. generation白名单按provider identity接受V1/V2各自声明的format/open mode，不把format动态猜测为provider。旧V1 active generation
   继续打开、查询、重建和回滚，不执行隐式格式升级。
3. build请求绑定当前`claim-graph` generation：V1覆盖根`source_generation`，V2覆盖`analytics.source_generation`。根或analytics
   不是JSON object时在Provider/Artifact I/O前失败；其他provider不能借该逻辑ID进入生命周期。
4. Engine external authority source把`claim-graph-analytics`映射到同一固定State read snapshot的Verified/Contested Claim流，shape/profile
   pass与emit pass继续独立，不收集全量delta。正式Runtime执行容量、内存、workspace、final readback与Manifest发布合同。
5. activate/query/stale/rebuild/restart/backup/restore复用provider-neutral现有路径。V2 open必须经`ArtifactStore::open_range`与
   `IndexMemoryRuntime::open_range`；任何打开/校验失败继续quarantine并进入rebuild，不允许回退旧分析值。
   `Database::verify`必须冻结active V2句柄并返回六文件`FullArtifact`证明；backup按Catalog复制并强校验全部未回收代际。
6. 查询请求增加显式`maximum_io_bytes`，默认2 GiB、允许1 byte～256 GiB，并在任何provider读取前校验；旧V1查询不消费I/O额度，
   V2的结果页、vertex映射与extent读取共用该硬上限，不能继续使用只适合eager provider的零I/O预算。Provider以
   `min(request limit, total rows - offset)`规划结果/identity上界，避免小结果被未使用的page limit虚假拒绝；仍按每个可能extent的
   最大读取量在首个I/O前保守预演。`offset == total rows`在完成root与snapshot校验后直接返回空页，不要求或发出data I/O。
7. OpenAPI provider枚举显式加入V2 identity。Engine持久集成测试必须位于仓库`${PERSISTENT_DIR}`文件系统，覆盖V2 build/activate/query、
   写入后stale、maintenance新代际、restart与backup restore；HTTP测试覆盖正式管理路由。正确性测试不作为HDD性能证据。

## 兼容与门禁

- V1现有Engine E2E保留，证明旧目录和旧provider仍可运行；V2使用独立E2E证明External admission和range-open。
- V2配置、descriptor、Manifest、watermark和source generation逐层交叉绑定；不能通过只修改Catalog或locator切换格式。
- strict Clippy、完整Engine/HTTP测试、备份恢复、正式文档和3,000行源码上限均为提交门禁。
- 十亿边/cgroup、物理HDD cold/warm、真实near-full/断电和当前提交ARM64原生成功仍独立开放，不因Engine接入而声明完成。
