# ADR-0436：Retention公开登记/失败转换与共通写入口

- 日期2026-10-09；基线9e1f8085；状态：两项公开写及共通基础已实现并专项验证，完整写生命周期仍Partial
- 承接ADR-0387/0433/0434/0435；原始全功能生产目标不变

实施记录：313bf88a先行设计，96f95de0补充预算/摘要；fa4acb6e实现，后续仅
测试修正/边界追加至dc1de717。32新增及261相关共293不同用例有效成功，
真实daemon写/TERM重启、strict/static/原cross通过，见[验证](../RETENTION_REGISTRATION_FAILURE_VERIFICATION.md)。
精准Storage prepare后过期暂停注入、完整WAL panic/进程组合及下述后续生命周期
仍开放；不以本单元替代原全功能或完整生产认证，未合主线，execution_ready=false。

## 计划及交付边界

历史父费/数量/config及内部中断发布恢复已有专项。本单元接通公开Rust与HTTP
register、显式fail及后续生命周期复用的管理身份、规范选项和非排队commit准入。
随后实现build/Ready单permit、完整Ready故障矩阵及公开激活/回滚/追平/回收/
scrub，再贯通五SDK/MCP写helper并做稳定批次L3/N。不把只登记称为完整控制面，
不提前开放未经Ready恢复故障验证的build接口。其余原始功能保持追踪，不缩减。

## 逻辑合同及模块

1. control-api新增write模块，仍不依赖物理实现：严格RegisterRequest包含provider
   （1..=128规范ASCII ID）、options JSON object（最多64KiB）、deadline_ms
   默认1000、范围1..=30000。provider/options必填，客户端不能输入generation、
   head、路径、digest/proof或tenant。options使用serde_json RawValue，避免先
   建立无预算Value树；body硬上限64KiB+512B，未知/重复顶层字段拒绝，嵌套由
   可信provider的严格typed parser验证。只增加raw_value编译feature，不升级版本。
2. FailRequest包含failure_code与同一deadline，公开code仅接受1..=64的
   `[A-Z][A-Z0-9_]*`脱敏符号，不接受路径/自由文本。generation来自路径/函数参数，
   非零；只Building或Ready可fail，其他状态409，缺失404，拒绝不写WAL。
3. WriteResponse固定generation/state/commit_seq/trace_id/idempotent_replay，
   无provider config/proof；state为原操作Building或Failed，不从当前记录拼响应。
   利用原ManagedWriteResponse.version保存原generation，核对原id及version；
   即使登记后已Failed/Reclaimed，同key仍返回原Building收据和原commit/trace。
   原生方法返回拥有预付费用的RetentionWriteReceipt，view借用上述DTO，Serialize
   不复制；提交前从原control子池保留1024B响应owner及16KiB请求元数据，最后
   receipt/body owner释放才退款，不在WAL后才发现无法准入响应。请求摘要采用
   长度分帧BLAKE3流式输入，避免把64KiB options编码成数倍大的整数数组。
4. engine/retention_control下拆identity/write/register/fail模块，不扩充engine.rs
   算法。共享请求摘要按操作版本、管理身份摘要、规范选项或generation/code及
   全部语义限制域分离。身份为受信嵌入式RetentionManageScope，包含实际subject、
   policy_generation、context digest；Debug脱敏。HTTP只能从真实principal创建，
   请求体不能伪造。system tenant校验在所有处理之前。

## Provider-neutral规范化

retention-runtime工厂增加可选canonicalize_options(options, deadline) SPI，默认
明确unsupported，不用raw JSON猜测等价。registry新增父费CanonicalRetentionOptions
owner；metadata预付覆盖两个64KiB输出，检查长度/capacity、原parent、deadline及
二次规范化幂等。新版适配器需实现该能力，既有bind/open消费者行为不变。
首个Paged adapter用现有严格typed options展开全部默认值并规范编码，拒绝未知/
重复字段和版本；Engine不按provider字符串分支。该静态步骤不做source/artifact
I/O，可在commit锁外完成；同key同义字段顺序/缺省默认展开返回同摘要。
公开登记随后用同规范bytes调用原bind_configuration，完整布局/codec/能力/内存
计划仍在WAL前校验。注册表与输出都来自原父预算，不增加孤立内存池。

## 耐久编排、准入与期限

- Database共通try_lock_commit遵循原writable/WAL/Storage/readiness前后检查，
  try_lock忙返回503 RETENTION_WRITE_BUSY，无排队/自旋；旧阻塞入口保持不变。
- register先静态规范化/摘要，再短guard内核对原幂等账本。首次从Catalog末项
  checked分配next generation并固定当前非零head；head=0返回409
  RETENTION_SOURCE_NOT_READY，不制造authority。绑定Building，走原Register
  Integration/WAL/Storage/原父及四项配额准入；不扫描四表/创建制品/改Active。
- fail先检查幂等，再只读metadata检查状态，使用原Fail Integration。与并行
  build交互由同commit gate保证：build将来必须在Ready前重验冻结Building。
- resources原内部commit方法允许传实际audit subject和可选原deadline；既有
  三调用入口传None，行为不变。新入口在Storage prepare后、WAL append前再
  检查deadline并释放准备对象；WAL开始后不抛期限放弃apply或伪称未提交。
- 公共方法接收caller Deadline并与请求限额取min，不重新计时；HTTP接收body
  用原started+30秒绝对界，解析后再收紧到request deadline，收取body耗时计入。
  成功提交后wire超时可返回408，同key恢复原收据；不自动重新提交或换代。
- 错误/upwind退款沿用原owner，WAL不确定结果沿用fence/reopen。同key内容/
  subject/policy/context/deadline/操作漂移409，拒绝不占用幂等key。

## HTTP与易用性

POST /v1/retention/generations，POST /v1/retention/generations/{generation}/fail，
均要求Idempotency-Key，成功200并有no-store/精确Content-Length及原协议头。
Action位28追加retention.manage，旧位/legacy24位不变；显式owner或明确allow
才获得，reader/writer/index_admin/operator/replica不继承，同时强制真实system
scope。鉴权先于path/header/body解析，错误不泄漏目录是否存在。

AppState保存原server body limit供手动受限收取取min；先reserve既有control读取
子池的有界body/RawValue重叠，再collect/serde，保留费用至调用结束。body超限/
非法JSON/content-type为400（沿用统一ErrorEnvelope），deadline408，quota/busy/
memory503，非法状态409。响应沿用受治理wire Bytes最后owner费用，不改health DTO。
OpenAPI和鉴权静态门禁同步，不伪造尚未实现的SDK/MCP写能力。使用说明明确两阶段
register/build不是原子事务，MCP管理写默认继续不开放。

## 验证卡与失效范围

负责人：主代理；影响：control DTO/工厂SPI/Paged adapter、Engine admission/
resources/control、HTTP auth/static-key/body及OpenAPI。直接消费者：原注册/
open/build工厂、Integration幂等/审计、WAL/Storage、Catalog、HTTP和后续客户端。
此前证据不能证明新公开路径或raw_value feature新组合；无运行中验收链。

- 先commit设计，添加真实HTTP POST登记应成功反例；旧GET-only路由实际405，
  编译成功才记行为反例。再实施功能，保留失败终态。
- L1：严格DTO/嵌套/长度/整数/未知字段；工厂规范化默认展开/幂等/父压/漂移；
  原head及generation分配、空head、不扫描/不创建制品、实际subject审计；
  同key在状态变化/重启/backup后原收据、身份/参数漂移拒绝；非排队busy、
  期限/预算/配额零耐久副作用、Failed/终态限制；授权先于非法Path/headers/
  巨大body、服务器较小body cap及父费用/Body最后owner；真实WAL失败fence。
- 稳定L2：control-api/runtime/Paged工厂、Engine control/catalog/runtime/recovery/
  backup及共通Integration/相关Index幂等、原WAL/Storage publication；HTTP
  retention/auth/static-key及真实daemon登记/fail/TERM重启幂等/审计与权限E2E。
  原默认并发/故障样本不变；失败只补影响范围，不重跑已有效L2。
- strict受影响组件/root default/all-features/daemon，fmt/架构/鉴权/OpenAPI/
  正式文档及原arm64 cross；固定Rust1.98.1/GCC14.2.0/musl、jobs2、8GiB
  保护、持久TMPDIR；冻结HEAD/输入/runner、Cargo JSON绑定程序/SHA与终态。
- 生命周期批次L3/production/五SDK/MCP写E2E；N包括原双原生/互换、物理HDD、
  30对/RSS/P99、故障/断电、安全/fuzz/长稳，不以虚拟盘或cross替代。
