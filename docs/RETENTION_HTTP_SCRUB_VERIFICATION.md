# Retention显式完整校验HTTP验证

- 日期：2026-10-10；本HTTP单元L1/L2通过，非全产品验收
- 先行设计：f2e4b172、9b1d329d，[ADR-0455](adr/0455-retention-http-explicit-scrub.md)
- 实现6b570dc0，编译接线修正16b0d4d2，观测夹具修正/最终受测edb9678d
- 分支feat/retention-runtime-spi；未合主线/未发布，execution_ready=false
- 用法：[代际完整校验](RETENTION_GENERATION_SCRUB.md)

## 实现与边界

新增POST /v1/retention/generations/{generation}/scrub，真正system范围的
retention.manage先于path/header/query/body解析。每次重新读取不可变base，
不接受query或Idempotency-Key；复用closed DTO、原body帽及从接收body起的
绝对期限。Ready/Active/Retired及只读副本可用；不写WAL/audit/outbox、不
安装/切换/修复/回收/清fence，不能解释为当前overlay或全库健康证明。

99行独立handler复用原生inspection、blocking dispatch和固定4096B脱敏
错误owner；成功响应上限2048B。实际排队/执行项持有输入及8192B dispatch
费用，caller abort不提前释放；原native permit及物理pin保持原生命周期。
外层准入/Join错误沿原有限ApiError分类，补no-store/精确Content-Length，
不假称已有worker预付owner。没有新增依赖/持久格式或更改原算法/预算/并发。
engine.rs保持1505行，新测试分为370/146/149行；架构3000行门禁通过。

## 反例、修正与终态

以下目录在功能工作树target/verification；保存源码/runner/程序SHA、命令、
stdout/stderr、阶段wall及gzip。验收期间HEAD与tracked输入冻结。

| 证据目录 / 源码 | 实际终态 |
|---|---|
| adr-0455.baseline.45oIDqfS / b20b33e8 | handle43430，11:48:04 UTC exit101；旧Router精确授权反例实际404，期望403 |
| adr-0455.l1.KfzreqN9 / 6b570dc0 | handle10522，12:00:53 UTC exit101；ApiError/native Error推断及测试私有夹具访问编译失败，未执行测试 |
| adr-0455.l1-fix.BtF5cYm4 / 16b0d4d2 | handle14258，12:03:51 UTC exit101；新增8通过/2失败，metrics元数据观测污染零I/O断言，并在测试持满配额后阻塞自身 |
| adr-0455.l1-observation.fQCyPm3Z / edb9678d | handle75973，12:06:35 UTC exit0；仅补三项调度用例及14工具合同，修正观测顺序，不放宽任何期限/配额 |
| adr-0455.l2.tn3VEKWF / edb9678d | handle92515，12:08:50 UTC exit0；一次默认并发API56、原生17、DTO21及strict/default/static/原ARM64 cross通过 |
| adr-0455.http.63DchlPN / edb9678d | handle46061，12:24:31 UTC exit0；普通服务daemon、OpenAPI、closed inventory15及新旧五项真实HTTP/TERM合同通过 |
| 同http/postflight.sh | handle69654 exit0；仅核验原输出/归档/程序/源码，去重113合同，不重新执行产品 |

慢body用例须在metrics()之后取零I/O快照；metadata暂停须在占满真实governor
四槽之前读head。metrics()自身执行受治理metadata，不是被测scrub业务I/O。
第二轮已过8项不重复计数，三项定向补验包含原两失败及相邻真实队列合同。
所有失败证据保留；未通过串行/重试、扩大产品期限或配额换绿。

## 实际去重覆盖

末态summary.json核验：113不同合同通过，12新增/101相关。API阶段15项
ignored中实际执行5项，另外10项SDK/MCP进程合同本轮未执行，不计通过。
L1子集、嵌套故障/重复调用和cross编译不累加为新用例；OpenAPI为静态合同
检查，不混入113项运行测试。

| 模块 | 通过 | 实际执行秒 |
|---|---:|---:|
| Retention API，原默认并发 | 56 | 10.08 |
| 原生scrub直接消费者 | 17 | 3.07 |
| control-api DTO | 21 | 0.00 |
| closed门禁工具 | 14 | 0.011 |
| 实际daemon新scrub/旧read/write/build/switch | 5 | 合计9.64 |

新增10项HTTP单元覆盖授权前置且不poll恶意body、重复真实读取及最后Bytes
父费、Active/Retired、严格body/重复字段/精确u64/headers/query/key、低配额
与生命周期拒绝、真实尾部损坏脱敏/还原、真正只读副本及原期限/真实blocking
队列/caller abort。真实metadata admission暂停时current-thread live仍响应，
abort后native昂贵permit及父费仍持有，释放设备槽后最终归零并可重新检查。

新daemon合同实际证明fresh读取、权限、closed输入、损坏时health不能替代
检查、还原再成功、audit/head无变化及TERM重启。daemon运行正常可写模式，
只读副本模式由上述HTTP单元实际验证，不混称进程模式认证。旧HTTP四项仍
执行原WAL故障/审计/原收据与重启合同；不冒称新scrub worker panic已注入。

OpenAPI核验closed请求/五限额/15必需响应字段、local refs、硬u64及deadline
边界、scope/full_artifact/zero writes、权限与有限status。常规客户端门禁
inventory14扩为15，新增真实scrub与同一daemon接线；本次不执行全15项，
后续L3才验完整SDK/MCP组合。

实际程序SHA-256，gzip解压摘要已核验：

```text
edb9678d Engine d9e5f7fc7010cdd1e379fba887ab51103df7911a822c21365da2888f125575a1
edb9678d daemon 01c29e19f0e90a8f1da9e018620d064a72dfcc059d95e5bb3c42dfd996c93a75
```

Engine为dev/all-features测试程序；daemon为普通默认服务features/dev，实际
Cargo确认opt0/debug assertions/overflow checks，无注入/benchmark/fuzz特性。
Rust1.98.1、GCC14.2.0与原ARM64 musl链；jobs2/incremental0、8GiB容量保护，
持久ext4 TMPDIR。Virtual Disk不是物理HDD认证。无专门清盘/上云/main修改。

最终Engine测试编译36.46秒，strict13.07秒，普通daemon编译46.81秒，cross
12.50秒；审批等待与执行分开。功能单元稳定后仅一次API L2，不重复整个
workspace/production、全分页/制品模块、全SDK或全配置E2E。

## 未关闭项

原0453两项组合期限失败仍开放。[ADR-0454](adr/0454-retention-deadline-tail-and-phase-reachability.md)
两项原参数syscall诊断分别通过，但不能冲销原失败或证明慢尾根因已修复。
本HTTP单元通过不使原完整相关L2或全产品变为通过。

五SDK/MCP新scrub接线、独立公开catch-up/reclaim、历史间歇根因、新完整
production/L3、扩展15项组合、双原生/互换、物理HDD、30对/质量/RSS/P99、
安全/fuzz/长稳仍开放；保持execution_ready=false，不合主线或发布。
