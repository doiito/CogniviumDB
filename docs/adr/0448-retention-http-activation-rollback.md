# ADR-0448：Retention HTTP 显式激活与回滚

- 日期：2026-10-10；基线e0b57f68
- 状态：ddbef03c先设计，e806f851旧路由反例，15767022实现；专项L1/L2通过

结果与程序/源码身份见[专项验证](../RETENTION_HTTP_SWITCH_VERIFICATION.md)。
71不同用例通过（16新/55相关），含四项实际daemon E2E；五SDK/MCP仍待接线。
未合主线/未发布，execution_ready=false；原生双架构/HDD/生产门禁另验。

## 功能单元与计划

原生activate/rollback已完成，网络控制面尚不存在。新增POST
`/v1/retention/generations/{generation}/activate`和`/rollback`，真实调用原生
协调器，不另建任务队列/重试器/候选或恢复协议。先提交本设计和旧路由真实
反例，再实现控制DTO、共通错误编码、handler、OpenAPI、用法及测试。
五SDK/MCP随后以独立单元接线，不把HTTP交付当完整客户端交付。

## 逻辑合同与身份

control-api新增`RetentionSwitchBody`：只有必填`expected_active`（显式null或
非零u64）和可省略的`limits`。generation只来自Path；不允许在body再次提供
generation、tenant、proof、head、path或provider。`into_request(generation)`
映射到已有`RetentionSwitchRequest`，共用显式Option反序列化、limits及原生
validate。Native DTO和其Rust调用布局不变；无flatten/宽松Value解析。

`RetentionManage`必须先于Uri/Path/HeaderMap/Body提取，真正system作用域及
独立retention.manage沿用既有授权和真实subject/context。query一律拒绝；
Idempotency-Key、Content-Type、读体与预付费用复用write工具。未知、重复、
负数、小数、溢出字段及generation=0拒绝；最大u64不能先转f64或usize截断。

首次activate允许expected_active=null；替换必须提供不同的当前active；rollback
不允许null且目标必须Retired。服务端配置、原30秒缺省及累计逻辑/设备I/O、
metadata/candidate/64条tail上限均不扩大，body接收/解析/排队/准备/提交/成功
编码共用起始绝对期限。现有read_body的有界30秒接收期限不因switch扩大。

## 模块、调度与失败所有权

新增`api/retention/switch.rs`，两条公开wrapper调用共通私有操作分派；只在
原字段验证后调用ADR-0447 dispatch。原input和8192B费用随真实工作项存活，
caller abort不提前退款；排队过期沿原Engine零I/O/零提交校验。共享昂贵permit
仍是唯一原生控制，不扩默认并发；不在HTTP自动重试CAS或重置期限。

抽取`api/retention/failure.rs`承载原build固定4096B owner/可信Envelope/固定
slice编码、status/code分类、1..128合法错误码及静态fallback。合同参数仅来自
静态代码（message、fallback_code/body），details为受信任Serialize。build
原2048B进展编码留在原模块，复用新内核；保留其原details键/错误码/message/
fallback/最后Bytes费用不变。不得在有限预付预算之外分配错误JSON String。

switch在worker内catch_unwind；普通错误沿原classification，但message为固定
脱敏文本、details为空object，不伪造原生未返回的物理ledger。panic/JoinError
使用503 RecoveryRequired `RETENTION_SWITCH_WORKER_FAILED`，要求原键/请求恢复；
不声称回滚已耐久记录。错误body继续持有dispatch费用到最后Bytes；成功沿原
受治理receipt编码。成功编码到期同样返回有限错误，不撤销已完成切换。
WAL开始后fence、runtime安装及提交锁外旧lease析构均由原生协调器负责。

## Wire、幂等与运维

成功200为原RetentionWriteResponse，state=active；加入OpenAPI原schema enum，
不把receipt当当前active/健康证明。当前activation/rollback原键重放保持原
commit/trace/Active操作结果，即使后来再次切换或跨TERM重启。语义/身份/limits
漂移409，拒绝自动换key补偿。与register/build/fail共用protocol header、
no-store、精确Content-Length，错误details不含实现路径/配置或任意内部文本。
文档明确准备、构建与切换是不同幂等事务；启动恢复仍完整校验制品。

## 验证卡与证据失效范围

影响control-api纯DTO、HTTP/错误owner共通内核及OpenAPI/运维用法；直接消费者
为原build错误合同、新switch与所有Retention handler。Engine/native算法、
storage/WAL/provider/持久格式不改；旧原生99进程/60 WAL场景可按源码证明复用，
但不能计本轮新执行。公共schema和共享body所有权立即升级本单元L2。

L1：旧Router未接线真实反例；纯DTO严格解析/显式null/最大u64无损映射；真实
register/build/activate、二代切换/Retired rollback与原收据重放/实际subject；
授权先于畸形输入、body/key/query/header/limits/状态/CAS拒绝零I/O零提交及
key仍可用、单permit竞争；成功/失败最后Bytes持费与脱敏最大错误边界。
当前线程executor的真实Storage暂停及caller abort持费/唯一提交；实际blocking
queue饱和的原1ms绝对期限、503有限准入、abort后持费、退款与零I/O。body延迟
消耗原期限；原生WAL Error/Panic在真实HTTP边界fence/关闭重开/原键恢复。
保持原期限/cap/默认并发与命名故障矩阵样本，不以夹具修正放松断言。

L2：control-api全单元、默认并发Retention API全合同（含原build进展/费用）；
精确原生switch admission/replay消费与原WAL/进程矩阵源码差异证明，真实daemon
两代activate/rollback、审计、权限/CAS、TERM重启及原收据重放，旧HTTPbuild/
write/read直接组合；受影响strict/default/static及原ARM64 cross。若公共错误
抽取改变协议/授权外层，补其直接消费者，不默认全workspace/全SDK/production。
最后稳定生命周期/客户端批次才L3，全产品N/物理HDD/双原生/长稳/安全仍必需。

每轮绑定冻结源码/输入/runner/程序SHA、实际case清单与终态；编译和执行wall
分开，ignored/0/旧程序不算新覆盖。Rust1.98.1、原GCC14.2.0/musl、jobs2、
8GiB保护、持久盘TMPDIR不变；不专门清盘/上云。每源文件小于3000行。
