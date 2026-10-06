# ADR-0367：真实稀疏模型的服务进程与HTTP验收

日期：2026-10-06。状态：Accepted；先设计后实现。

## 问题与验收边界

ADR-0364～0366通过真实模型与公开Engine生命周期，但没有证明生产daemon能从共用配置启动，
也没有覆盖HTTP配置序列化、认证、索引管理和重启后的检索。普通daemon E2E未加载真实模型，不能替代。
主线`b436d9e2`正在组合验收；本项使用独立分支，不改动其受测源码，不降低主线门槛。

## 模块与执行设计

- 复用固定离线资产清单和现有Fixture；不新增下载地址、模型缓存或推理实现。
- 从Engine专项抽出共用fixture配置、Observation与Retrieval请求构造，保证两项测试使用同一模型、
  canonical配置、512 MiB查询子池和显式8 GiB功能fixture父配额；不将配额视为RSS证据。
- 独立HTTP业务模块与进程/HTTP辅助模块；同一`tests/sparse_real_model.rs`新增显式ignored入口。
  测试入口缺少资产必须失败，默认workspace忽略不算模型通过；显式脚本顺序执行Engine和HTTP两项。
- 启动Cargo提供的真实`cogniviumd`，不以进程内router代替。仅监听动态loopback端口，端口竞争失败，
  不连接既有服务；配置文件含空格路径。首次CLI覆盖无效环境配置，重启改为环境配置入口。
  ready准入先检查本子进程私有日志中的结构化ready事件及精确address，再进行HTTP探测；
  不能仅以端口上任意进程返回200证明当前子进程已绑定。共用fixture父配额为单一常量，CLI由它派生。
- 清除子进程继承配置，仅显式传入必要本机动态库/临时目录和测试配置；关闭自动索引维护以固定水位。
  原生加载ready预算180秒、请求30秒、停机30秒均为功能fixture上限，不充当吞吐或启动SLA。
- 进程guard保证错误/panic也kill/wait，无裸后台子进程；stdout/stderr使用独立文件避免pipe死锁。
  失败保留私有测试目录与原始日志，成功清理只涉及本fixture所有目录。
- 业务写入/GraphRAG复用公开Rust SDK；尚未纳入SDK的索引管理通过现有HTTP合同访问，
  dev-only HTTP依赖复用工作区已有版本，禁proxy/redirect、限response字节与deadline，不手写协议。

## 必须证明的流程

1. 真模型daemon ready；错误凭证401，普通tenant对system索引管理403，负例不产生generation。
2. SDK写入两tenant witness并同key重放；system HTTP build/activate和同key重放，规范JSON Value配置不被误拒。
3. strict GraphRAG必须包含精确witness、`learned_sparse`来源、generation及等于snapshot的watermark；
   不允许以仅BM25结果、空结果、任意降级或无模型ready充当通过，tenant间不可串读。
4. 在线增量、Claim状态upsert/delete、替代generation、激活和rollback之后重复独立typed结果断言。
5. TERM正常停机后以相同配置执行正式verify、backup、verify-backup，再通过环境配置重启原库；
   使用验证后的备份seed恢复库并启动新daemon，验证持久索引、delta和tenant过滤。
6. CLI与环境配置均通过真实模型路径；所有正常子进程退出成功，维护verify必须含sparse FullArtifact。

## 门禁与后续

先格式/严格Clippy与编译，显式执行原生x86-64 HTTP专项和既有真实Engine专项，再跑相关进程配置回归、
架构/正式文档与固定GCC ARM64交叉。分支通过后仍须主线同源码组合验收。
本项不关闭原生ARM64运行、中英文质量、native RSS/吞吐/P99、原生取消、物理HDD、
长期故障/稳定性、第八槽和完整production profile；不得把功能测试的时间上限转述为性能通过。
普通`cargo test`产生test/debug制品，只记录功能证据；production-profile的真实模型HTTP运行须单独执行并记录，
既有不加载模型的production daemon E2E不能代替该项。

## 首轮真实HTTP执行后的oracle细化（修改前）

`http-first.log`记录首次在build/replay后失败：测试把首个generation错误固定为1，实际为2。
Engine现有分配规则是已知generation最大值（空目录以1为基准）再加1；不能修改该生产规则来迁就夹具。
授权零发布改为通过system管理GET取得拒绝前/后的完整generation列表并逐值比较；
健康build/replay后断言仅新增一个generation且等于响应身份，不硬编码起始值，也不取消零发布检查。
失败现场与原始日志保留，不计作产品身份匹配回归或已有修复通过。
