# ADR-0429：Retention公共读取接口、鉴权及受治理wire

- 日期：2026-10-09
- 状态：Accepted（Engine/HTTP专项通过）；f094bd75先设计、548432da实现；SDK/MCP未交付
- 基线：1386da87；承接ADR-0387/0428，完整生命周期及生产目标不缩减

## 交付计划与依赖

本功能单元接通真实公共Engine及HTTP list/get/health；其后接Rust/Python
sync+async/TypeScript及默认关闭的MCP管理读取工具，并做真实daemon调用。
写生命周期仍按0387的历史父预算、Ready恢复和WAL前原子准备依赖推进，
不以本读取单元替代register/build/activate/catch-up/rollback/reclaim/scrub。

## 细节设计

1. 新增独立retention-control-api，依赖仅common/retention-api/serde。
   逻辑请求及响应不泄漏Catalog、provider、路径、config或物理页布局；
   DTO可供各客户端复用，HTTP与Engine调度分别放独立小模块。
2. 追加Action位27为retention.read，旧位和legacy owner的24位保持不变。
   显式owner拥有新能力，reader/writer/index_admin/operator/replica不继承。
   同时要求实际principal的tenant为system；鉴权与scope检查必须早于
   Query/Path解析、Catalog读取及任何文件访问。不信任body tenant。
3. GET /v1/retention/generations：limit默认64/硬上限256；maximum_examined
   默认256/上限4096；maximum_output_bytes默认32768/上限131072；deadline_ms
   默认1000/上限30000且只能收紧。最大原始query4096B，continuation JSON
   在serde解析前最多512B；未知字段/重复字段拒绝，不吞错重置到第一页。
   既有Catalog筛选/检查数/期限/输出限额仍执行，空筛选页也推进。
4. GET /v1/retention/generations/{generation}返回紧凑metadata；零/非法
   generation拒绝、不存在404。GET /v1/retention/health返回目录统计及固定
   runtime观察。health不触发恢复、追平、scrub、文件读或全量hash；明确其
   不是存储健康认证。数据库state及runtime只用try_read，忙返回稳定背压。
   health中的Catalog与runtime是分别观测，不伪称跨锁原子一致快照。
5. 公共continuation复用固定0428 DTO；Catalog新增scoped export/resume，
   keyed MAC附加域分离的scope摘要。scope绑定实际subject、policy generation
   及授权context，不改变旧进程内/未scoped游标的规范MAC及已有消费者。
   每次续页仍重新鉴权；其他身份、策略/context变化、重启、目录变更拒绝。
   无MAC key持久化或新存储format兼容层。
6. Engine返回页继续拥有原Catalog reservation，Serialize仅借用rows，
   不复制为无预算Vec。每数据库一个1MiB共享读取池来自原process父预算，
   页面、解析中的continuation和序列化body共享该池，不每请求另建孤立池。
   共通wire-json模块复用精确计数/固定slice写入原语；两遍序列化长度漂移
   失败关闭。Bytes最后owner归还body费用；先页后wire的重叠峰值一起准入。
   整个response envelope有实际字节上限；不把原row数组界当成响应界。
7. 原Catalog busy/cursor/limit、deadline及memory错误映射稳定HTTP合同：
   失效游标409 RETENTION_CATALOG_CURSOR；忙/资源不足503 retryable；
   非法输入400、deadline408；返回no-store及精确Content-Length。权限
   拒绝不暴露目录、generation存在性或解析错误。既有业务reaper权限不变。

## 验证卡

- 负责人：当前开发代理；生产模块：control DTO、Catalog scoped MAC、
  Engine read/runtime compact observation、HTTP与Action；直接消费者为
  原query wire及Catalog页、HTTP auth/static-key、随后SDK/MCP。
- L1：DTO严格限额/极值、scoped MAC身份漂移、公开Engine非system拒绝、
  过期/预算/父费用、真正授权先于解析、各普通角色及tenant owner拒绝、
  真实分页/空筛选推进/失效409、无配置泄漏、最后body owner释放。
- L2：新增全部测试，原Catalog/Engine Catalog消费者、Query wire原消费者
  与相关HTTP授权合同；strict两feature、架构/正式文档及原ARM64 cross。
  不重跑无影响governor/WAL/全workspace；公共客户端接通后必须实际E2E。
- L3：与全部读取客户端及后续生命周期形成稳定集成批次后；N按原0387
  配对目录/并发性能和双原生/物理HDD合同执行，未执行不记通过。
- 原工具链Rust1.98.1/GCC14.2.0/musl、jobs2、持久TMPDIR及8GiB保护不变。
  运行时冻结source/docs/runner，实际程序绑定；编译与执行耗时分别记录。

当前未关闭1ms/Retired原失败、Ready恢复、历史常驻预算、全部公共写接口、
完整组合及生产认证继续保持Partial和execution_ready=false。

## 实际验收

新26与相关107项通过；真实daemon重放目录、跨页、正常TERM及重启后旧
token409通过，handle34404于02:14:33 UTC终态0。两种strict/static/原cross
通过，不是原生ARM64/production证据。进程夹具编译失败和沙箱bind拒绝
保留；27791a6c仅测试修正，获准后复用原编译产物续跑，未重跑新25或全
产品。详见[验证](../RETENTION_PUBLIC_READ_VERIFICATION.md)与
[用法](../RETENTION_PUBLIC_READ.md)。

具体下一依赖：客户端typed映射、共享endpoint/fixture、整数精度与响应
读取边界、MCP显式allowlist，再执行真实客户端/daemon调用。独立1MiB
读取池为上限，同时取process父cap的较小值；不会因既有较小父池配置
增加无法准入的默认限制。新增ResourceBudget只收紧deadline供此直接
消费者使用，原账户额度及原消费者行为保持不变。
