# ADR-0466：Go/Java保留代际规划与终态客户端

- 日期：2026-10-11；状态：已实施，相关L1/L2通过；完整产品认证仍开放
- 基线：c616e6df；完整原方案/生产门禁范围不缩减

## 计划、边界及直接消费者

实施与结果见[验证记录](../RETENTION_GO_JAVA_RECLAMATION_VERIFICATION.md)，
用法见[指南](../RETENTION_GO_JAVA_RECLAMATION.md)。下文保留先行设计和验收范围。

接完最后两个语言的三helper：有界advisory plan、显式Retired回收及Failed
废弃。先提交本设计和两个旧surface失败反例，再实现、局部L1收敛及一次
两语言L2/相关实际进程。不修改Engine/HTTP/WAL/格式/锁/算法，不重复无影响
Rust/MCP/Python/TS全模块。独立公开catch-up、原paged慢尾、稳定L3及全部N
仍开放，不把五SDK/MCP已接线当完整产品生产验收。

## 公共模型与易用性

Go新增独立models/commands及持久化/plan parser/terminal parser文件。
PlanRetentionReclamation(ctx,*request)及WithOptions；要求显式非nil request，
DefaultRetentionReclamationPlanRequest(operation)显式operation参数，不能从
零值或nil推导策略。两个写helper沿用(ctx,key,*request)及WithOptions。
NewRetentionReclaimRequest(generations,revision)/NewRetentionDiscardFailedRequest
填有限grace/limits默认；字段仍符合Go可变struct习惯。u64全uint64，页/扫描/
输出/期限为有界int。Generations由调用方拥有；命令在分配前验证1..256长度
及非零严格递增，再复制slice与所有标量/continuation指针，发送后响应解析
只使用私有快照。调用方不能在准备快照时并发修改原请求（Go数据竞争不受支持），
不把传输后的安全快照宣传成无锁并发编辑。响应slice独立拥有，不缓存/共享。

Go两终态请求实现json.Marshaler/json.Unmarshaler，保存完整CAS/grace/limits，
有限完整closed wire；失败不改变receiver，nil receiver也返回INVALID_REQUEST。
先8192字节帽，再整数精确/重复字段解析，再完整验证，最后一次赋值。planner
continuation用*string区分nil与无效空字符串，返回完整opaque JSON字符串。

Java8新增final请求/返回模型、终态参数共通值对象和两类codec；CogniviumClient
只接线。PlanRequest(operation)要求显式enum，fluent with方法返回新不可变值；
终态构造器(List<BigInteger>,revision)在1..256帽内严格检查并防御性复制集合，
以ClientException INVALID_REQUEST报告非法集合/CAS；withLimits/grace保持
不可变。u64全BigInteger，列表unmodifiable、元素和嵌套模型不可变，不依赖
调用方集合。三helper每项两个重载（默认/RequestOptions或key/options），不
增加模糊默认operation或字符串集合别名。终态request.toJson()/fromJson()
持久化完整规范请求；完整closed decode只接收8192字节，凭据/key另行保存。

## 共通合同与复用

严格沿0464/0465：三固定POST路径，真正system retention.manage；plan无key，
写恰好原稳定key。server deadline独立于更短transport timeout/取消，不自动
分页、重试、排序、去重、刷新CAS、拆批、purge、修复或补偿。plan不是租约/
健康证明，pending不是物理删除完成。BUSY保持原retryable分类，调用方显式
决定是否原请求原key确认；未知结果不能换键或猜CAS。

复用已有exact JSON、closed object、原catalog token、InspectionLimits、
key/trace/timeout及单次transport。提取Go旧write的key/trace纯校验供新旧
消费者使用；提取Java旧receipt trace校验供新旧收据共用，既有成功规则不放宽。
Java RawJsonObject.validate新增内部显式cap重载，原默认65536不变；
RetentionProofCodec.exact新增显式cap重载，原2048不变，新plan最多131072、
终态8192。这样保留ASCII hex语法预检及整数/深度/节点帽，不复制JSON解析器，
也不因原2048帽误拒绝完整规划页。原token的结构校验/编码仅改package可见供
复用，不认证服务端MAC。Java共享预算编码/解码供新功能复用，不改变旧switch/
scrub wire。每源文件<3000行；无新运行时依赖。

plan严格operation/grace、行数≤limit、rows≤examined≤扫描帽、严格generation
顺序/输入after、冻结head/revision/epoch/token前进及有限字节；Retired必须
retiredAt≤head且gracePending与age一致，合格状态只能Eligible/Busy，其他
只能IncompatibleLifecycle。终态必须完整原operation/集合/state/非零commit/
规范trace；fresh必须progress、replay必须null。checked总量不溢出且≤集合，
Retired等于集合数量、Failed允许无绑定；零quarantined时bytes为零。
planning transport帽min(client,request.maxOutput)，terminal min(client,8192)，
成功/错误先帽后parse。所有原error/details/脱敏/取消/单次交换规则保持。

## 验证卡与证据失效范围

L1：两旧surface实际失败；共享v1-retention-reclamation.json golden精确u64/
默认body/固定path/key/options、完整参数持久化与原键重放；非法集合/CAS/grace/
资源/续页/timeout等零交换；成功闭合/未知/遗漏/转义重复/浮点/溢出/UTF8/hex、
policy/生命周期/grace/head/epoch/顺序/token进展、fresh/replay/null/计数和字节
帽。Go传输后修改slice/标量不影响解析及atomic decode，Java集合防御复制/
不可变、全六重载、原错误/超时/取消无隐藏交换。

L2：Go完整test/vet/race（单独去重，环境live跳过不算通过）；Java全模块
--release8/-Xlint:all/-Werror及major52、现有TLS/真实transport，构建实际Go/
Java程序，不跑其他SDK全模块。常规check-client-sdk接入新Java合同；closed
process inventory21→22，只新增一个Go/Java实际plan/terminal跨客户端/权限/
审计/TERM/旧token case。本轮新case加旧Go/Java write/switch/scrub/core五链；
原core验证普通传输共通消费者。root新夹具编译/strict/default/原cross/static。

真实准备两个Retired、Active及两有绑定/两无绑定Failed；两语言分别fresh，
保存完整规范请求/原key/原receipt到持久盘，互用对方原请求/key重放，TERM后
仍原commit/trace及null progress。保持实际集合/原帽/期限/默认并发，不用
两个并发必须成功oracle；权限/参数漂移/旧token错误不增WAL或审计，原
Active保持、最终verify。未变普通daemon通过production source diff/SHA复用，
不冒用旧SDK程序；原失败、编译与harness耗时分别保存。运行中的HEAD/源码/
文档/runner冻结至精确handle终态。README改变包内容只复验相应制品/静态。

稳定全22/production/全SDK为L3；原全部N/双原生/物理HDD/真实模型/长稳/
安全不降级。沿Rust1.98.1、原GCC14.2.0/交叉链、jobs2/incremental0及原Go
CGO编译器，持久ext4 TMPDIR和8GiB容量保护，不专门清盘或上云。
