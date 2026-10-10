# ADR-0455：Retention HTTP显式代际完整校验

- 日期：2026-10-10；状态：已实现，HTTP单元L1/L2通过，完整产品仍未验收
- 前置：0453原生scrub、0447 blocking dispatch、0448有限错误内核
- 原0453/0454并发期限失败仍开放；execution_ready=false

## 功能与合同

新增POST /v1/retention/generations/{generation}/scrub，直接调用既有原生
scrub_retention_generation。仅真正system范围的retention.manage；授权
在Uri/Path/header/body解析前完成。generation仅从Path取得，非零u64，
body复用closed RetentionScrubRequest/RetentionInspectionLimits。不新增
持久格式/依赖/权限动作/任务队列/原生算法，不复制factory/CRC/codec/hash。

不接受任何query或Idempotency-Key，包括重复/空key：每次应实际重新读取，
不产生可重放写收据。Content-Type为唯一application/json，读体复用已有有限
read_body与服务端body帽，default与硬限制不扩大。body接收/解析/实际blocking
排队/全部校验/成功编码共用从handler起算的绝对期限，不在阶段间重置。

200返回既有RetentionScrubResponse，scope只能base_artifact；明确是不可变
base、开始时catalog_revision/base_seq，不是current overlay/authority历史/
备份/全库健康。保留no-store、精确Content-Length、标准protocol header。
允许只读副本；不写WAL/audit/outbox、安装/切换/修复/回收或清fence。

## 模块与所有权

新增api/retention/scrub.rs，复用dispatch::run及failure::encode固定4096B
诊断owner，不改旧build/switch错误合同。input与8192B dispatch费用属于真实
排队/执行项，caller abort不提前释放。原生昂贵permit及物理pin由原会话持有；
不持Engine state/commit锁做I/O，不在async executor直接hash/读盘。

成功以既有受治理encode_retention_read编码2048B响应；失败沿原status/code
分类、固定脱敏message、details={}，无路径/config/任意原始错误或伪进展。
有限诊断编码不延长业务期限/重试I/O。worker内catch_unwind与JoinError返回
503 Backpressure RETENTION_SCRUB_WORKER_FAILED，固定提示本次未完成；这是
只读操作，不伪称WAL恢复或要求不存在的original key，不自行fence数据库。
其他原生RecoveryRequired仍沿原分类，不把损坏/到期吞成成功。

## 验证卡

先加入真实路由授权反例，旧Router应404而非期望403，保留终态再接线。
L1覆盖：无权限/非system/显式deny先于畸形输入及body poll；真实Ready重复
读取与原head/目录/audit不变，Active/Retired；closed/重复/未知/类型/溢出/
零/硬限/headers/query/key/缺失目标/状态拒绝；文件尾损坏而health仍观察；
成功/失败最后Bytes父费与脱敏；慢body与真实blocking队列原1ms到期、排队
caller abort持费及低额度503；真实governor全部permit占满，使实际worker
在metadata admission队列停留，current-thread live响应和abort后原native
昂贵permit仍忙、费用仍存，释放后最终归零。仅增加test-only governor借用
helper，不插入生产暂停钩子，不改默认并发或期限。

L2一次默认并发Retention API（原读取/write/build/switch/failure/dispatch）、
原生scrub直接消费者17项及DTO合同；实际普通features daemon重复scrub、
权限/严格body/真实尾损坏失败、还原后成功、TERM重启再真实读取、head/audit
不变。旧HTTP四项直接消费者；OpenAPI路径/有限closed schema、格式、架构、
正式文档、root strict/default与原ARM64 cross。没有改native算法/共享内核，
0453相关pager/Store/恢复正例可按差异/程序身份复用，不再默认全分页/制品模块。

本单元不冒充五SDK/MCP接线或原历史并发根因关闭；后续独立客户端单元及稳定
生命周期批次L3/N仍必需。冻结候选后执行，记录程序/输入/源码/runner SHA和
编译/执行wall。Rust1.98.1/原GCC与musl链、jobs2/incremental0、8GiB保护、
持久TMPDIR，不专门清盘/上云；每源文件不超过3000行。

外层dispatch准入/Join失败仍用原有限ApiError分类/JSON，没有物理观察；本handler
补no-store及精确Content-Length，不把它伪称已有worker预付owner。worker内的
普通/native/编码/panic错误才复用固定4096B带dispatch owner的诊断路径。
新真实scrub进程case加入原closed Retention门禁，14扩为15，沿用默认服务
features与实际程序身份核验；只增加SCRUB_DAEMON接线及对应工具合同，不使
本次L2默认执行原全SDK/MCP14项。后续L3会完整执行扩展后的15项。

最终受测edb9678d，113不同合同通过（12新/101相关），原失败保留，详见
[HTTP验证记录](../RETENTION_HTTP_SCRUB_VERIFICATION.md)。五SDK/MCP新scrub、
原组合期限根因及完整L3/N继续开放，execution_ready=false。
