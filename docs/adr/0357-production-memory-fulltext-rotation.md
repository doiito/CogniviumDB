# ADR 0357：Production Complete Memory分页全文轮转

- 状态：Implemented；专项和完整workspace回归通过，软件切片验收关闭，非功能及硬件门禁仍开放
- 日期：2026-10-05
- 关联：ADR-0088、0188、0350～0356

## 计划与范围

按设计、实现、验证顺序接通八槽注册表中的第六槽`memory-fulltext`。复用生产分页全文provider和三提交生命周期，不新建
Memory专用全文算法。基础引擎可用与生产轮转认证分开：本ADR关闭软件切片，物理介质、专属故障/性能、原生双架构和长稳
仍为独立开放门禁。随后继续第七、八槽及完整profile，不缩小全部生产级目标。

## 设计

### 模块与可复用身份

新增`workload/memory_witness.rs`纯函数模块，由不可变`WindowProgram`中的durable mutation推导tenant、稳定ID、token、
agent、kind、event time、content/source digest及commit seq。写入和查询oracle共用该定义；不扫描当前Memory集合来猜预期结果。
所有序位计算、时间转换和半开范围加法checked。证据只绑定一个代表性durable mutation，内存不随历史窗口增长。

`ActiveIndexExpectations`增加可选Memory witness；执行器在收集catalog代际后绑定当前窗口计划。未绑定witness却要求Memory
查询时必须失败关闭。此上下文随既有expectation传到累计检索和恢复回调，避免增加各worker接口的散落参数。
`indexes/memory_oracle.rs`独占公开`search_memories`请求构造和typed响应验证；不访问provider私有posting。
所有文件保持3,000行以内。

### 查询与独立验证

当前快照查询必须精确等于传入authority head，显式`effective_at = 0`避免恢复时钟漂移。durable记录没有TTL，因此结果不依赖
当前时钟。查询设置计划中的结果、候选及deadline上限，并要求trace：

- All：唯一token加`durable`，结合agent/kind及单毫秒半开event范围，只返回完整预期记录；
- Any：唯一token与确定性不存在term，不附加公共term，只返回预期记录；
- All含不存在term、错误tenant、错误kind、排除event range：必须为空；
- 历史查询固定durable commit seq：必须返回同一权威版本，走`authority_version_scan`，reason精确为
  `HISTORICAL_SNAPSHOT`，不得伪装为当前索引查询。

当前响应必须走`memory_index_intersection`，全文generation/watermark与catalog expectation一致，没有fallback；候选、
intersection、authority examined均存在且受预算约束，matched/返回行数符合预期。正例核对tenant/id、version/system time、
kind/agent、text/content、source digest、provenance、event time、TTL及deleted，而非仅核对ID。
每次oracle隔离采样分页全文backend计数，不接受CRC failure增长；基座正例必须有实际data read和page verification增长。
增量正例不能强制有磁盘读取（纯overlay可以不读基座），但必须具备相同代际、watermark和权威结果证明。

响应按独立tag加入现有WindowOracle，不虚增不可变operation计数。恢复回调也执行相同Memory oracle；前五槽累计证明继续执行，
图分析保持既有stale失败关闭，不因Memory轮转误标追平。

### 生命周期与验证顺序

默认第24窗口从head 519开始，业务/Memory/TTL后head 543；build/activate/reclaim分别到544/545/546。
active generation 2、base snapshot 543、delta watermark 546，要求持久artifact及`FullArtifact` scrub。
第25窗口新写Memory后head 566，保持generation 2/base 543，delta推进566，证明真实overlay。集成测试保留第24窗口的
计划witness，再使用第25窗口的catalog expectation验证旧基座与新增量；同一backup和原库重开重复两组查询及前五槽oracle。

将build/activate/reclaim已提交前缀矩阵扩展至六槽18case；该矩阵证明已提交前缀恢复，不冒充进程中途故障矩阵。
先运行纯函数/负例/25窗口与前缀专项，再执行soak、全workspace测试、strict Clippy、production build、架构/正式文档、
SDK/MCP/daemon E2E及固定GCC 14.2.0 ARM64交叉门禁。测试临时目录必须在仓库持久盘，不使用tmpfs性能证据。

## 仍开放

Memory全文专属Error/panic/exit/TERM/KILL与发布不确定性、并发reader/重建、RSS及build/query/scrub/reclaim分布；物理HDD/NVMe
cold/warm、near-full/ENOSPC与断电；原生x64/ARM64互产互读和真实24h/7d/30d；第七、八槽和完整profile。

## 实现期设计补充：跨窗口目录推进

25窗口专项揭示：ADR-0356的consistency-aware推进只在durable replay外层及生命周期分支调用，普通在线Knowledge、Management、
Integration调用各自apply函数时没有进入外层，导致前一轮Resource目录watermark停留455而runtime已推进。
DeltaAware全文目录也不能永远停留构建期。修复必须放在三类记录的共通apply尾部，在线与恢复走同一合同，而不是在soak oracle
中容忍不一致。目录推进涵盖`Synchronous`与`DeltaAware`，不涵盖`EventuallyConsistent`图分析；后者只能由其显式生命周期推进。
DeltaAware目录watermark表示权威delta的可重放覆盖点，不单独证明runtime健康；查询验证仍要求相同runtime generation/watermark、
无fallback和实际backend证据。失败provider继续由既有rebuild queue/fallback治理，不能借目录推进宣称健康。
新增引擎回归必须同时覆盖在线写、WAL重开、备份恢复及stale图分析首次trigger保持稳定。

### 恢复后量化基座的独立锚定

32窗口容量配置的centroid分区中，新增量向量的近邻probe可能合法地没有该tenant的基座posting。恢复后计数从零开始，
不能要求任意增量查询都读取量化基座，也不能通过降低既有非零量化证明绕过。累计expectation新增常量大小的向量基座锚：
从同一plan的首窗口Knowledge mutation纯函数推导token、embedding和identity digest，明确属于首个向量构建的基座。
独立公开Strict retrieval必须返回该digest对应Claim且具有vector channel，并证明隔离查询期间量化records/pages/bytes非零增长、
无预算或deadline中止。新模块`vector_base_oracle.rs`分别在累计检索和恢复回调运行；当前增量查询继续执行既有oracle。
该probe纳入窗口摘要，不虚增operation计数；不得读取私有index或从返回结果生成锚。构造首窗口只用于推导身份，不执行历史写入。
