# ADR-0456：Retention显式scrub的Rust SDK与MCP接线

- 日期2026-10-10；状态：已实现，本单元L1/L2通过，完整产品尚未验收
- 前置0453原生检查、0455已验证HTTP；原组合期限两失败仍开放
- 本单元不是五语言全量或全产品验收，execution_ready=false

## 公共合同与易用性

Rust Client新增scrub_retention_generation(generation, &RetentionScrubRequest)
及with_options，返回既有RetentionScrubResponse；重导出inspection DTO，不
自建另一份响应类型。Endpoint为固定非零精确u64 POST/scrub，required body、
requires_idempotency=false；不接受key/approval，不生成key，不自动重试或
缓存证明。复用execute_bounded单次传输/协议/错误/敏感凭据脱敏，4096B错误
上限与2048B成功上限同时受较小client cap约束。保留原client timeout/options，
不扩大限额或改写body业务deadline；网络超时不等于后台检查已停止。

请求复用limits.validate；success按closed DTO解码，拒绝generation不匹配、
非Ready/Active/Retired、full_artifact=false、设备写非零、checked_artifacts=0，
以及candidate/logical/device read/metadata超过本请求的上限。scope类型只
允许base_artifact；不添加未经原证明保证的计数间大小关系。服务端错误保持
原status/code/retryable，但retryable不是SDK自动重试开关。

MCP新增默认关闭的cognivium_retention_scrub，仅显式tools启用；仍由绑定
凭据的真正system retention.manage授权，工具参数不能提供tenant/token/path/
权限/幂等key。arguments为closed {generation: canonical nonzero u64 string,
request?: closed RetentionScrubRequest}；省略request等于{}，null拒绝。四项
资源限额用非零精确十进制string，deadline_ms仍为1..604800000整数。输出
12个u64字段全部精确string，15字段closed/required，state三个合法值、
scope=base_artifact、full_artifact=true、device_write_bytes="0"。沿原read_tool
只读/非破坏性注解，但描述明确fresh物理I/O、不可缓存或隐式重试；不会因为
工具read-only就放开默认暴露或改用retention.read。

## 模块化与复用

Client新增独立retention_scrub模块，固定endpoint与薄方法不混入keyed write。
MCP新增retention_scrub及schema模块，adapter薄转发。将既有switch的四资源
字段、decimal限额转换及五项closed schema构造提到retention_contract共通
内核；switch只附加原maximum_tail_commits，保持原CAS/key/default合同。
沿用原StrictJsonLineReader在任何Value解码前拒绝原始/转义等价duplicate，
保持帧/depth/nodes/结果/并发/EOF原限额，不另加特殊JSON入口。

## 验证卡与影响边界

先提交实际MCP工具正例，原catalog未注册应-32602而非成功；保留终态后实现。
L1：SDK固定无key endpoint/full-u64/默认及tightened options、无效请求零调用、
closed/重复/缺失/越限响应、2048/4096与较小cap、错误/timeout只一次且不
泄漏原始诊断；MCP显式启用/默认关闭/closed schema/decimal精度/所有无效
shape与预算零网络、有限错误、结果帽及原始重复帧零网络。

L2一次client与MCP各all-targets及strict，实际正常daemon/MCP新scrub链与
既有Rust/MCP read/write/switch三进程消费者；新链包括权限、fresh两次、
metadata拒绝、真实损坏/还原、audit/head不变与TERM后再检查，原始duplicate
限额帧通过真实stdio拒绝。root strict/default、原cross、架构/正式文档、
golden请求/响应合同；HTTP/native未变，其0455精确证据按差异/身份复用。

新真实客户端case加入closed常规门禁15→16，绑定同一SCRUB_DAEMON和新
SCRUB_MCP；工具合同及inventory需更新，本L2不执行无影响的全语言16项。
Python/TS/Go/Java独立单元随后接线，稳定批次L3执行完整扩展组合；原历史
期限慢尾及N（双原生/物理HDD/安全/长稳等）不因本单元通过而关闭。

固定Rust1.98.1/原GCC与musl链、jobs2/incremental0/8GiB保护、持久TMPDIR。
候选冻结后验收并记录源码/runner/程序SHA与编译/执行wall；不专门清盘或上云，
每个源文件≤3000行。不改Engine/WAL/格式/底层索引算法/业务期限/默认并发。

最终实现/受测cc9b8c94，137不同合同通过（17新/120相关），含实际正常服务
新旧五进程链。详见[客户端验证](../RETENTION_SCRUB_CLIENT_VERIFICATION.md)；
另四语言及原期限失败/L3/N仍开放，execution_ready=false。
