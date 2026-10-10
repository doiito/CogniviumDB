# ADR-0449：显式切换客户端与MCP无歧义输入

- 日期：2026-10-10；基线23c57f2a；状态：9b9840d8先设计，专项L1/L2通过

实现53321192，最终受测ffd7a556；109不同用例通过（22新/87相关），含三条
实际进程链。原反例/编译/夹具/沙箱/合同失败及程序身份见
[专项验证](../RETENTION_SWITCH_CLIENT_VERIFICATION.md)。四语言SDK切换及生产
认证仍开放；未合主线/未发布，execution_ready=false。

## 功能单元与顺序

HTTP activate/rollback已由0448交付。本单元提供Rust SDK两对typed helper及
显式allowlist MCP两项工具；先提交设计和旧MCP工具未注册反例，再实现、L1、
稳定候选L2。Python/TS/Go/Java接线为后续单元，不借此宣布全部客户端完成。
无Engine/原生算法/WAL/格式/依赖/默认昂贵并发变化。

## SDK与共通schema

SDK导出原RetentionSwitchBody/Limits；方法activate_retention_generation和
rollback_retention_generation接收generation、key、&Body，另有_with_options
只从原RequestOptions取key。新retention_write/switch.rs复用原retention_write
有限传输及2048B原收据校验；映射到原Native Request并validate(rollback)后才
发网。返回只接受目标generation、Active、非零commit及原trace；精确u64不
转浮点。原4096B响应帽/较小配置、超时只能收紧、approval拒绝均不变。
网络超时不代表回滚，没有换key、自动重试、自动读取CAS或默认首次激活。

MCP新增cognivium_retention_activate/rollback，默认off，read_only=false、
destructive=true、idempotent=true、open_world=false。generation/key/request
均必填；request.expected_active必须显式null或规范非零u64十进制字符串。
rollback拒绝null、target=expected拒绝；limits可省略，四项大资源u64用规范
非零十进制字符串；deadline_ms及maximum_tail_commits是安全范围整数。
默认值来自原DTO（30秒、10m候选、128/256GiB、1m metadata、tail64），不
扩大服务端配置/原上限。顶层/request/limits闭合；实际管理身份只来自绑定token。

retention_switch/{schema.rs}分离工具逻辑/schema；adapter子模块仅委托SDK。
retention_contract抽取旧三写与新切换复用的keyed-command和receipt schema
构造；旧三写state枚举/默认值/默认off/进展装饰不变，新切换仅Active。
输出generation/commit为精确十进制字符串；错误沿原有限安全code/trace，
不透传raw/details，不在switch错误伪造build progress。

## 原始JSON歧义与有界预解码

当前rmcp将arguments解码为Value之后，重复字段已丢失，deny_unknown_fields
无法发现重复CAS。新增StrictJsonLineReader作为生产stdio入口；保留原通用
BoundedLineReader字节guard接口供原消费者，严格reader内部组合该guard和
BufReader，完整验证一帧后才向rmcp暴露任一字节。上游短读/Pending、多个frame、
无末尾newline、CRLF、正常EOF drain/异常cancel均明确处理。

单frame Vec按需fallible扩容，显式capacity不超过原max_message_bytes+1；
内部BufReader固定8KiB，不增加产品frame cap。check子模块用Serde seed/visitor
只解析形状和各对象解码后的key集合，不构造第二份Value、不保存标量内容。
所有对象拒绝重复key（含Unicode转义等价），不同对象同名key合法；JSON字符串
中的options_json仍是不解释的原字符串，保留其内部重复字段供provider验证。
predecode在整个envelope上使用原max_json_depth/max_json_nodes值，不扩大数值；
原dispatch arguments检查保留。边界更早且覆盖整个frame，文档明确此语义。
解析错误/重复/shape/分配失败为固定脱敏InvalidData并取消连接，不回显字段/
值/serde错误；当前帧不得触发上游写，先前合法帧不是可撤销事务。
库嵌入者必须使用严格reader才能获得原始帧保证，Value调用本身不宣称能发现
已经被调用方丢弃的重复字段。额外一遍扫描/有限key集合有成本，不宣称吞吐加速。

## 验证卡与证据失效

生产影响SDK write子模块、MCP工具/adapter/schema、生产stdio framing入口。
直接消费者：原三管理写、read、全部MCP工具及进程连接关闭。HTTP/Engine/存储
源码不改，0448 HTTP/native矩阵可按源码摘要/差异复用，不能计为本轮新执行。

L1：旧工具未注册真实反例；SDK两操作精确u64/null/limits/path/options/原收据、
invalid零发网、错误/不确定性只发送一次、malformed success及响应/request cap。
MCP默认off/完整schema/显式CAS/规范整数与scope注入拒绝零发网、精确body/收据、
错误脱敏/有限结果/无build进展；predecode重复/escaped-key/嵌套/合法重复对象、
字符串原样、depth/node精确界、分片/CRLF/多帧/EOF/Pending/异常cancel及内存界。
真实服务反例不能仅由schema字符串检查代替。

L2：SDK retention write/read及传输/HTTP/golden直接消费者；MCP全部默认非忽略
组件/stdio合同（不把未配置live或ignored当覆盖）。新真实SDK↔MCP↔daemon两代
交叉activate/rollback、权限/CAS/key仍可用、实际subject/audit、旧收据/TERM重启/
离线verify；旧管理写/读实际组合再验。实际MCP进程原始重复CAS输入拒绝零提交，
保留原网络5秒/MCP30秒与EOF2秒默认。受影响strict/default/static/原cross。
不默认完整workspace/production/全语言/全配置；相关客户端及剩余生命周期
稳定批次后L3。性能/完整安全fuzz/双原生/HDD/长稳等N仍独立开放。

每轮冻结HEAD/输入/runner/实际程序SHA及终态；0/ignored/cross/历史程序不算
新行为覆盖，编译与执行wall分开。Rust1.98.1/原GCC14.2.0/cross、jobs2、8GiB
保护、持久ext4 TMPDIR、每文件3000行内保持；未清盘、未上云、不改main用户变更。
