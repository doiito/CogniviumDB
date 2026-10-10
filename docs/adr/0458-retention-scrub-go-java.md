# ADR-0458：Go与Java的显式代际scrub

- 日期2026-10-10；状态：先行设计，8e1efa36实现；专项L1/L2通过
- 前置0453/0455～0457；完整产品与原期限失败仍未关闭，execution_ready=false

## 计划与公共合同

Go新增ScrubRetentionGeneration(ctx, generation, request)及WithOptions，target
为非零uint64；nil request使用DefaultRetentionScrubRequest有限默认，非nil
必须完整有效，零值拒绝。公开RetentionInspectionLimits及RetentionScrubRequest/
Response沿既有snake_case JSON；响应12个u64用uint64，不经过float64。
调用前复制全部标量limits，响应校验不读取已被调用方修改的原request；Go
仍不支持调用方并发修改request。请求MarshalJSON验证、UnmarshalJSON只接受
完整closed有界持久化shape，失败不修改receiver，不能静默丢弃未知/重复值。

Java新增scrubRetentionGeneration的BigInteger/String target：generation-only、
generation/request、generation/request/RequestOptions共六入口。null request
等于defaults；request/inspection limits/response均不可变，四资源及12个响应
u64保持BigInteger；规范非零十进制string沿原generation校验。Java8公开ABI
不变，新增class仍--release8/major52，不引入库或新网络实现。

固定required-body POST /v1/retention/generations/{generation}/scrub，无query/
key/approval；原单次transport、版本/媒体/redirect/取消/错误/网络deadline
不变，不缓存证明、隐式重试、延长body deadline或观察health代替检查。
默认五限额沿共享golden，deadline1..604800000，四资源1..u64::MAX；options
只收紧原配置timeout，cancel/timeout不证明后台检查停止。错误4096B传输帽、
成功2048B帽均受较小client cap约束，原APIError/ApiException status/code/
retryable/raw保留，字符串表示不暴露任意message。

closed十五字段响应拒绝unknown/missing/原始或转义重复/非整数/越u64；目标
一致、state只Ready/Active/Retired、scope仅base_artifact、full_artifact=true、
checked_artifacts>0、device_write_bytes=0，candidate/logical/read/metadata
不超过本请求限额。不增加未经证明的其他计数大小关系，不将partial/error
当成功。不写WAL/audit、安装/修复/回收/清fence，不证明overlay或全库健康。

## 模块化与复用

Go独立scrub codec/models/persisted-JSON模块，inspection validator及默认
由switch通过标量转换复用，保留switch字段名/JSON/CAS/key/tail/持久化合同。
Java独立codec/三个DTO；SwitchLimits组合InspectionLimits保留原所有builder/
getter与tail接口，四资源编码/检查提到共通RetentionLimitsCodec，write继续
原deadline校验。Client及Endpoint只做固定薄编排，源文件≤3000行。

Java完整整数解码复用JsonObjectParser与现有syntax-only RawJsonObject检验，
不新建parser或宽松数字入口。Go复用decodeExactJSON/retentionObject与原
doEncoded非重放传输，request.GetBody仍nil；不改Engine/HTTP/底层算法/
依赖/WAL/格式/原预算/默认并发。

实现细化：Java原write/progress的2048B syntax/exact入口独立为共通
RetentionProofCodec，供三种closed报告复用；内容与帽不变。两个常规SDK
测试入口明确使用原GCC14.2.0配置Go CGO，避免默认ccache只读失败。

## 验证卡与证据边界

先提交Go及Java reflection公共surface正例，旧类/实际Go方法应缺失而失败；
保留终态后实现。L1：固定无key endpoint/default/full-u64、fresh两次/快照/
immutable、非法target/全limits/options/ctx及key/approval零传输；Go持久化
closed/重复/越限/失败atomic；完整证明closed/缺失/类型/错目标/状态/预算、
2048/4096/较小cap、原错误/timeout/transport/cancel一尝试。Java所有六入口。

L2一次Go全SDK test/vet/race、Java8全部原合同/新scrub/严格编译/major52/
原TLS合同；工具合同及closed inventory17→18。新实际Go/Java到普通daemon
链：权限/tenant403、metadata503、每phase重复fresh、真实schedule尾字节
损坏500/还原、TERM后再检查、完整报告/audit/head不变及离线verify；复用
原Runner/持久物理夹具/有界进程，Go/Java程序/类实际归档。
本L2仅新增及原Go/Java read/write/switch/core五进程直接消费；root strict/
default/原ARM64 cross/static。HTTP/native及Rust/MCP/Python/TS未变，按差异
复用其证据，不重跑全workspace或其他SDK。候选/runner冻结，记录实际
输入/源码/程序摘要、去重case/skip与编译/执行wall；失败按影响续跑。

固定Rust1.98.1/原GCC与ARM64链、jobs2/incremental0、持久ext4 TMPDIR、
8GiB容量保护，不专门清盘/上云，不改main用户文件。稳定批次L3执行完整
18项/production；原paged期限失败/慢尾、独立公开catch-up/reclaim、双原生/
互换/物理HDD/质量/30对/RSS/P99/安全/fuzz/长稳仍开放，不提前声明生产就绪。

实际终态、失败保留、735不同合同与范围边界见[验证记录](../RETENTION_GO_JAVA_SCRUB_VERIFICATION.md)。
