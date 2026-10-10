# Retention Rust SDK与MCP显式scrub验证

- 日期2026-10-10；本单元L1/L2通过，非全产品认证
- 先行设计db3a0d73，[ADR-0456](adr/0456-retention-scrub-rust-client-and-mcp.md)
- 旧工具反例5c464e6b；实现与最终受测cc9b8c94
- 分支feat/retention-runtime-spi；未合主线/未发布，execution_ready=false
- 用法：[代际完整校验](RETENTION_GENERATION_SCRUB.md)

## 交付与模块化

Rust Client提供scrub_retention_generation及with_options，重导出原inspection
DTO，固定非零精确u64 POST/scrub与required body，无幂等key/approval/query。
复用原单次有限Transport/协议/错误/timeout，4096B传输帽与2048B成功帽同时
受较小client配置约束；不缓存、自动重试、改写body deadline或扩大服务端预算。
closed响应另校验目标/状态/FullArtifact、checked_artifacts非零、设备写零和
本请求四项累计预算；不把有限错误或局部计数当成功证明。

MCP工具cognivium_retention_scrub默认关闭，必须精确allowlist启用；真正system
retention.manage仍由daemon核验，不能从参数注入tenant/token/path/key。target
及四项大资源限额用规范非零u64十进制字符串，deadline为有界整数；输出12个
u64全部转精确字符串，15字段closed/required，scope仅base_artifact。
只读/非破坏性注解不是缓存证明或隐式重试许可，错误不透传任意raw/details。

新增Client74行、MCP dispatch53/schema50、薄adapter；四项限额规范化与五限额
schema构造抽到共通retention_contract（共150行），switch复用并保持原CAS/key/
tail/default合同。Client管理写与scrub测试复用同一记录/timeout传输夹具。
真实进程测试独立279行，engine.rs仍1505行；3000行门禁通过。未改Engine/
HTTP/原生索引算法/WAL/格式/依赖/原预算/默认并发；0455未变证明按差异复用，
不重跑整个API/原生/分页/制品模块，也不将旧证据重复计入本轮覆盖。

## 反例与实际终态

以下目录位于功能工作树target/verification，包含冻结源码/runner/程序SHA、
Cargo JSON、命令/stdout/stderr、阶段wall及gzip归档。

| 目录 / 源码 | 实际终态 |
|---|---|
| adr-0456.baseline.5cC5ljpH / 5c464e6b | handle28200，12:33:35 UTC exit1；测试编译通过，runner错误使用不支持的artifact kind=test，行为尚未执行 |
| adr-0456.baseline-run.P3Y0eKtP / 同5c464e6b | handle96875，12:34:01 UTC exit101；复用同一次成功Cargo流，以integration-test选实际程序，旧工具正例实际未注册而失败 |
| adr-0456.l1.8FkIr8QX / cc9b8c94 | handle42999，12:42:11 UTC exit0；SDK新7、MCP新8及门禁工具15通过 |
| adr-0456.l2.yyse8R78 / cc9b8c94 | handle9886，13:17:58 UTC exit0；一次两crate all-targets、root/SDK/MCP strict、正常服务五进程链/default/cross/static通过 |
| 同l2/postflight.sh | handle68647 exit0；仅核验实际原输出/程序/归档并去重，不重新执行产品 |

首个runner选择失败没有被当成行为反例；仅续原未执行case，不重新编译。
实际反例、原错误终态与归档保留。产品实现首轮L1及一次模块L2均通过，未
扩大产品deadline、配额、默认并发或改变命名门禁样本。授权等待不计编译/
测试执行成本，确认同一handle终态后才更新tracked文档。

## 去重覆盖与直接消费者

末态summary.json核验137不同合同通过，17新增/120相关。新增为SDK7、MCP8、
门禁工具1、新实际scrub进程1；L1子集、重复调用、嵌套输入/TERM场景不累加。

| 范围 | 有效通过 | 边界 |
|---|---:|---|
| Rust Client各target | 48 | lib6/golden1/HTTP6/read9/scrub7/write-switch16/transport3；另live-service因未配地址提前返回，不计通过 |
| MCP各target | 69 | lib26/read7/scrub8/switch6/write10/stdio12；bin-test0仅编译、独立性能1 ignored不计通过 |
| closed门禁工具 | 15 | 同源码L1实际结果复用，不额外重跑/重复加 |
| 实际普通daemon/MCP | 5 | 新SDK-MCP scrub、原Rust-MCP read/write/switch与原HTTP scrub |

两crate实际有效执行合计0.59秒，五进程case合计8.70秒；guard、归档、编译和
审批等待单列。实际Engine测试编译1分31秒、正常服务两个binary编译43.51秒，
不是产品请求延迟或性能认证。

SDK覆盖full-u64/默认/单次fresh、tightened timeout不改body deadline、非法
目标/limits/key/approval/options零网络、closed/缺失/重复/类型/伪造证明及
超本请求预算响应、2048/4096/较小cap、原status/code/retryable及timeout不重试。
ServerError保留原raw/message/details供显式诊断；Display不打印原message，
不能声称其Debug会隐藏所有服务端详情。凭据仍由原敏感header机制脱敏。

MCP覆盖默认off零网络、精确schema/十进制/default、非法身份/shape/预算零
网络、错误脱敏/结果帽/伪造响应拒绝；实际StrictJsonLineReader对target、转义
等价target、嵌套deadline及limits重复字段零上游调用。没有替换原全帧预解码。

真实新链覆盖Rust/MCP权限与租户拒绝、default off、每次检查、metadata预算
失败、真实schedule.data尾部损坏（health仍正常）/还原、两种客户端新检查、
原始重复帧无响应、audit/head不变、TERM重启后再检查与离线verify。错误无
完整证明或文件路径；未注入新的worker panic，不冒称该分支实际执行。
三条旧Rust/MCP链确认共通限额抽取后的read/write/switch、审计与原收据重启
合同仍有效；HTTP scrub未改，额外验证实际正常服务的新组合消费。

常规closed inventory15→16，新增同一SCRUB_DAEMON/SCRUB_MCP绑定；实际
inventory核验16项，按影响只执行上述5项，另外11项本轮未执行。完整扩展16项
将在稳定批次L3执行，不把inventory/0项/ignored/cross计为行为通过。

## 程序、环境与剩余要求

实际程序SHA-256及gzip解压摘要已核验；unit MCP与全部16个test target也各自
归档，普通服务重建覆盖同路径时不把两个features的程序身份混用。

```text
cc9b8c94 Engine 6de7826c5f0db1ef35c38f8a1297774c1fedac7f3a87ef07885a66abf07d7331
cc9b8c94 daemon c8ffd1831e4e6b9b95f3ab2d55534a124a5513d6d631bd5d858f16a5a0a8bf4c
cc9b8c94 MCP    ded0176aad533c97d2b00b892279e6e8dbfc5a4c0626fefccce48e2c637fac18
```

Engine为dev/all-features harness，两个服务binary为普通features/dev；Cargo
核实opt0/debug assertions/overflow checks及无注入/benchmark/fuzz特性。
Rust1.98.1、原GCC14.2.0与ARM64 musl链、jobs2/incremental0、8GiB容量保护，
持久ext4 TMPDIR；Virtual Disk不作物理HDD认证。未专门清盘/上云，main用户
.gitignore摘要仍为0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

Python/TS/Go/Java新scrub仍待接线；独立公开catch-up/reclaim、原两项paged期限
组合失败/历史慢尾、扩展16项完整组合、新production/L3、双原生/互换、物理
HDD、30对/质量/RSS/P99、安全/fuzz/长稳仍开放。保持execution_ready=false，
不把本单元通过当成全产品生产就绪，不合主线或发布。
