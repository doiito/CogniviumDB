# ADR-0457：Python与TypeScript的显式代际scrub

- 日期2026-10-10；状态：已实现，本单元L1/L2通过，完整产品尚未验收
- 前置0453/0455/0456；完整目标不变，execution_ready=false

## 计划与公共合同

Python Client与AsyncClient新增scrub_retention_generation(generation,
request=None, *, timeout=None)，返回冻结RetentionScrubResponse；独立冻结
RetentionInspectionLimits/RetentionScrubRequest与响应模型。省略request用有限
默认，Python整数保留完整u64；无key/approval参数或隐式作用域。

TypeScript新增scrubRetentionGeneration(generation, request={}, options={})，
target沿现有bigint/规范十进制string/安全number入口，四资源限额仅bigint，
deadlineMs仅安全有界number；所有响应u64为bigint。request、limits及options
在首次await前完成closed data-descriptor快照，拒绝未知字段/访问器/symbol/
非普通原型，不静默丢弃key/approval/tenant/token。返回冻结对象。

两语言均固定POST /v1/retention/generations/{nonzero-u64}/scrub、required
body、无query/key；复用现有单次有界transport/错误/版本/媒体/取消。默认
及收紧网络期限不改body业务deadline，timeout不表示后台已停；fresh检查
无成功缓存、自动重试、自动health观察、修复/安装/回收。服务端原授权不变。

请求limits五项默认与0456共享golden一致；deadline1..604800000，四资源
1..u64::MAX。4096B错误/传输帽及2048B成功帽受更小客户端配置约束。
closed成功15字段/无重复/缺失/非整数/越u64，target一致、状态仅Ready/
Active/Retired、scope仅base_artifact、full_artifact=true、checked_artifacts>0、
device_write_bytes=0，candidate/logical/device/metadata各不超过本请求预算。
不发明checked_bytes等计数间未被服务端保证的关系；完整base报告不证明
当前overlay或全库健康。保留原ServerError status/code/retryable/raw诊断，
字符串表示不暴露任意message，retryable不触发自动重试。

## 模块化

每语言独立retention-scrub codec与models，Client只有薄编排。Python将
resource/deadline验证抽取为共通retention_limits，switch保留原tail/CAS/key。
TypeScript将snapshot/deadline与四资源默认/编码提到retention-contract，
write/switch/scrub复用；原build/写合同不变。避免扩大Engine/HTTP/格式/
WAL/依赖/算法或默认并发范围；源文件均≤3000行。

## 验证卡、证据失效与后续门禁

先提交Python sync/async公共surface正例，旧版应缺方法而失败，保留原终态。
L1：两语言新精确golden/default/fresh/immutable/snapshot；非法target、
shape、limits、timeout及key/approval零上游；closed/重复/错目标/类型/
越预算/伪造证明拒绝；成功/错误/较小cap、原错误及timeout不重试，TS取消。

L2：Python全SDK pytest/strict lint/type/可复现制品及安装smoke，TS全SDK
test/lint/type/build/制品；共通抽取影响原write/switch，故两模块完整验收。
一次真实普通daemon链运行Python sync/async和TS：每次fresh两次、manage/
tenant权限、metadata预算拒绝、物理schedule尾部损坏/还原、TERM后再检查；
health/audit/head不变。复用已有Runner、真实物理Ready夹具与有界进程管理。
追加closed常规inventory16→17及相同daemon/Python/Node/SDK-root绑定，
工具合同必验；本L2仅新语言scrub与原语言read/write/switch四进程直接消费。
root strict/default/原cross/static；普通daemon重建并记录Cargo实际身份。

0456 Rust/MCP及HTTP/原生底层源码未变，已验收证据按差异复用，不重新累加；
新完整17项在稳定批次L3，Go/Java新scrub另单元。原两个paged期限组合
失败/慢尾、独立公开catch-up/reclaim、production/L3、双原生/物理HDD/
质量/RSS/P99/安全/长稳仍开放，不因本单元通过关闭。

冻结候选/runner/程序摘要后执行并记录实际case、忽略/未执行与编译/执行wall。
固定Rust1.98.1/原GCC及ARM64链、jobs2/incremental0、8GiB容量保护、持久
ext4 TMPDIR；不专门清盘/上云，不改原期限/预算/样本数或用户main改动。

最终实现7b3d6d46，仅TS保存证明夹具49accb28修正；327不同合同通过（28新/
299相关），两项未配置live跳过不计。原沙箱/cwd/原型夹具失败保留，按影响
续跑未完成项并复用未变生产代码/程序证据。详见[验证](../RETENTION_LANGUAGE_SCRUB_VERIFICATION.md)。
