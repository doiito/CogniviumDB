# Retention规划与显式终态HTTP验证记录

日期2026-10-11（Asia/Shanghai）；[先行设计](adr/0463-http-retention-plan-and-terminal-control.md)。
HTTP单元L1/L2通过；完整ADR-0387/生产认证仍开放，execution_ready=false。

## 实现与失败

108c7df5先设计，72229f11加入真实旧router反例，三个实际请求均404而非预期
400；wrapper正确确认exit101。f557f332实施三POST入口、严格公共响应、
新合同/进程与closed19门禁。661e82ea只修正测试私有边界接线：复用现有
readonly重开、共通真实pin夹具、兄弟HTTP诊断helper测试可见性；不扩大
生产Database可见性或改变生产表达式。最终661e82ea冻结实际执行完整相关链。

新plan/terminal模块86/133行，最大新增测试469行，全部源文件<3000行。
共用dispatch/read_body、Database原生控制、failure预付固定slice，scrub原
有限dispatch错误封装抽为共通函数，语义不变。没有复制物理删除器、WAL、
分页器或provider-specific协议；持久格式、依赖、默认期限/资源/并发不变。

公共physical进展DTO从原生receipt移到control API，保留根导出及原字段，
补严格Deserialize。HTTP借用原逻辑receipt编码，独立physical_progress；
fresh实际数量、重放明确null，原生Receipt的Serialize仍只输出原逻辑。
最大256个u64/128字节trace最坏转义/全部最大计数编码证明8KiB上限；
实际成功/诊断Bytes owner各自持父费至最后clone析构。

证据在持久ext4 target/verification，下表时间均为2026-10-10 UTC。

| 目录末段 / handle | 终态与意义 |
|---|---|
| adr-0463.red.Znzd0bXC / 48665 | 19:15:03 exit0；旧真实三路由404的预期失败留存 |
| adr-0463.l1.skkyHLKv / 69842 | 19:23:01 exit101；DTO2通过，root测试E0603/E0616拒绝私有引用 |
| adr-0463.resume.zdlU61HM / 2586 | 19:25:50 exit0；661e82ea原失败/新增14/tooling18/strict通过 |
| 同目录l2.sh / 74548 | 19:31:19 exit0；共通HTTP/原生消费者/API/default/cross/static/普通服务通过 |
| 同目录e2e.sh / 88638 | 19:32:12 exit0；授权本机端口后新生命周期与原build/switch/scrub四HTTP通过 |
| 同目录postflight.py / 4804 | exit0；源码/runner/归档/程序、准确清单和去重结果核验137 |

保留首轮编译失败；没有修改期限/帽/样本来绕过失败。只续未完成的root链，
最终API完整28已包含最初DTO2，不重复相加。整个候选/runner在各具体handle
终态前冻结，未因观察超时重启。E2E为普通daemon，不以all-feature测试服务
替代。product-build复核default features、opt0/debug assertions/overflow
checks且不带fault-injection/hdd-benchmark/fuzzing；MCP仅构建不计执行。

| 受测661e82ea实际程序 | SHA256 |
|---|---|
| Engine all-feature lib | eaf96bafe055fc93bf55c001bff838a9cc5b48061f71a71ab3a8336cf4f1d436 |
| 普通dev daemon | cecf61782d72bc0d892a46c805f598db8dca30acbba67352accda5b8a3e232e4 |
| 普通dev MCP，仅构建 | a1c09639081010cc4ea2b2753c09112af8921bb9ddba392c35cf7ad9a4650e7a |

source/runner/l2/E2E/cases、Cargo JSON、程序摘要及Engine/daemon/MCP gzip均
通过只读核验。root817仅作inventory，按实际范围筛选，未声称全Engine执行。
新closed19核验后仅执行4，另外15项未执行；原process diagnostic4项被排除。

## 实际覆盖与成本

| 实际范围，原默认并发 | passed / ignored | harness wall秒 |
|---|---|---|
| HTTP retention，排除process模块 | 67 / 0 | 17.86 |
| 原生terminal | 13 / 1 | 100.48 |
| 原生plan | 7 / 0 | 2.74 |
| control API crate | 28 / 0 | 0.00 |
| 门禁工具 | 18 / 0 | 0.012 |
| 普通daemon新生命周期组合 | 1 / 0 | 1.61 |
| 普通daemon原build/switch/scrub | 3 / 0 | 0.72 / 1.20 / 0.87 |

共137不同命名case（18新/119相关）：新增HTTP14、DTO2、普通进程1、工具1。
原缺失反例属于14，L1与L2重叠不累计。一个terminal child ignored不计通过。
新HTTP故障父case实际覆盖2操作×2 WAL点×Error/Panic=8场；旧原生父矩阵
再次覆盖40场WAL与60场Exit/TERM/KILL，场景不再计成独立命名case或新功能。

三入口UnreadBody授权优先、严格输入/方法/headers/精确集合、grace/CAS/整批
状态拒绝；真实pin Busy后原key成功及无绑定Failed、原active/runtime不变；
只读规划真实文件/WAL零改变、冻结head/token身份/策略、只读副本、损坏
manifest脱敏、预算拒绝及最后Bytes clone释放费用均通过。真实慢body、
六个blocking queue/abort组合、两种终态storage prepared pause和计划实际
metadata等待证明原期限/有限派发费/异步live/断连后的工作所有权。

普通进程实际验证新规划/两终态、权限、无额外规划审计、单次管理审计及
可信subject、物理隔离数量；TERM重启原key重放null进展、旧计划token409、
原active2保持及公开重开verify。不是只编译、mock transport或skip成功。

编译/guard wall：旧反例39.045秒，首轮失败root14.039，最终root40.435；
strict17.039/default13.051/原cross17.042/普通服务31.045秒，分别记录，不
用harness时长掩盖构建。L2 19:27:56至19:31:19为3分23秒；L1及审批/观察
另计，不把等待算产品时延。不重复workspace软件/production/全SDK/19链。

沿用Rust1.98.1/GCC14.2.0/原ARM64交叉链、jobs2/incremental0、持久TMPDIR
及8GiB保护；strict/default/architecture/formal-docs/product-features/fmt通过。
cross为原workspace/all-target/all-feature编译，不能当ARM64原生执行。
未专门清盘、上云或改变main用户.gitignore。

## 剩余目标

HTTP三入口已交付，五SDK/显式MCP规划、回收与Failed废弃helper尚未实现，
独立公开catch-up仍开放。19项完整组合/new L3/production及双原生/互换、
真实物理HDD、30对/RSS/P99、near-full/断电、fuzz/安全/真实长稳仍待完成。
0453原两项paged期限慢尾根因未关闭；本轮没有重跑未变Local/paged全库，
更不能凭本轮新HTTP成功冲销旧失败。原方案全部特性/生产要求不缩减；
功能分支未合主线/未发布，execution_ready=false。
