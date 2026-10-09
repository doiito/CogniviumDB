# ADR-0440：Retention HTTP构建的有界调度与独立物理进展

- 日期2026-10-09；基线752e4aea；状态：已实施，HTTP专项L1/L2通过
- 完整原始生产目标不变；本单元为HTTP register→build→Ready，不自动激活

0c1f298e先行设计及旧路由404真实反例；09640670实施，最终受测ec0bb1b9
取得12新/89相关共101不同用例通过及strict/static/原cross。编译夹具和沙箱
失败保留；见[实际验证](../RETENTION_HTTP_BUILD_VERIFICATION.md)。本功能通过
不等于全产品生产就绪；SDK/MCP管理写及其余生命周期/L3/N仍开放。

## 计划与边界

新增POST /v1/retention/generations/{generation}/build，直接调用ADR-0438/0439
原生协调器；不另建构建器、任务数据库、预算池或后台重试。先用实际Router和
真实Database登记Building证明旧路由不可调用，再实施和验收。SDK/MCP构建
接线及activate/rollback/catch-up/reclaim/scrub属于后续必需功能，不宣称完成。

## 合同与模块

RetentionManage提取必须先于Uri、Path、HeaderMap和Body；只允许真正system
作用域，沿用原授权策略/上下文和实际subject。复用write模块的query拒绝、
单个规范Idempotency-Key（1..512）、application/json、预付有界读体及期限
工具。严格RetentionBuildRequest沿用全部u64字段、缺省/服务器上限和摘要；
不接受客户端provider、identity、proof、path、tenant、head。HTTP不修改原期限、
并发、I/O/内存cap或持久格式。请求起点包括读体、解析、排队、构建和成功编码。

api.rs已2974行，先把原ApiError和ErrorEnvelope拆到api/error_response.rs，
保持api::ApiError公开路径、旧响应映射、查询错误详情和鉴权响应不变；提取
只读status/code分类供新模块复用。新接口放api/retention/build.rs，错误编码
独立build/response.rs；control-api新增独立纯数字progress DTO，IO字段为纯
计数，不依赖Engine/provider/governor。所有文件继续小于3000行。

## 有界所有权和调度

读体沿用原1MiB control子池，先预付maximum_body*4+4096，再接收/严格解析。
解析后额外从同池预付8192B dispatch/diagnostic owner，之后才复制key和构造
scope。两个reservation都随Arc<Database>、有限key/scope、Copy请求及原绝对
期限移入spawn_blocking闭包，直至工作结束；不得只在HTTP future持有费用。
所有排队/执行闭包至少保留8192+4096B，即使客户端断连也不能无限排队；池
不足在派发前503。原生单Database昂贵permit仍是唯一重构建许可，不扩并发。
8192B包含固定4096B错误owner、Bytes/Box所有权开销及固定worker开销；input
费用覆盖解析及key/scope。成功body用原governed JSON编码并持费到最后Bytes。

不对JoinHandle使用会遗弃费用的外层timeout，不abort正在完成WAL的线程。
排队后过期由原入口在任何源/制品I/O前拒绝。断连只能丢响应，已派发任务
继续受同一原deadline/预算/单permit约束，直到原finish/fence或合作取消。
文件系统本身不可中断的系统调用不承诺硬实时；没有新后台无界重试。原生
异常unwind沿用fence/退款；在闭包内捕获后返回非retryable恢复错误且观测为
null，不以新零ledger掩盖未知进展。意外join失败不自动重新调用或改变状态。

## 响应和不确定结果

成功200仍是原不可变RetentionWriteResponse（state=ready）；无需重建的精确
重放保持原generation/commit/trace，即使当前已经Failed，或跨进程重启。
不把当前状态、I/O进展混入逻辑收据。响应JSON、精确Content-Length、no-store。

进入原生协调器后的失败沿用已有status/code/retryable语义，但message使用
固定脱敏文本，code仅接受1..128个大写字母/数字/下划线，否则固定失败码。
details仍为string-map，以retention_build_progress_v1承载紧凑JSON字符串：
version=1、recovered_publication_bytes、可空io十个实际计数、可空两项剩余预算。
这是独立实际物理进展，不是Ready/回滚证明；null是未开始或不可观测，不是假零。
编码期间保留原RetentionBuildFailure/Receipt及其reservation。成功编码若期限
已到或内存拒绝，返回同一实际progress，不撤销已经完成的Ready，提示原key恢复。

错误诊断只用固定栈buffer及已经预付的4096B owner，转Bytes后保留dispatch
reservation至最后body所有者；不再申请共享内存，池已满也不丢实际物理进展。
这是原期限到期之后的有限纯CPU错误报告，不续期业务/IO，不调用任何Engine
方法、不写WAL、不重做工作。progress临时buffer2048B，最终4096B，两次固定
slice写入，最坏u64/128B code边界测试；意外编码合同失败用固定静态500且
progress不可用，不能伪造成功或数字。未派发的格式/鉴权拒绝沿用原ApiError。

## 影响与验证卡

负责人主代理；影响HTTP模块、纯DTO、OpenAPI，及仅cfg(test)准备暂停的访问
范围。不改原生构建/持久提交/工厂算法；既有原生20 WAL/33进程/3期限矩阵
仍为原实现证据，本次公共API路径单独验证，不重复把旧样本计作新增通过。

- L1：旧路由真实反例；HTTP登记→build→Ready；所有角色/真实system/显式
  manage/deny与授权先于错误path/header/body；严格u64/未知重复/溢出/缺省、
  cap及原key可重试；原生服务器上限/缺失/状态冲突与实际失败进展。
- 当前线程Tokio执行器中，在实际Storage prepare暂停构建时liveness仍响应；
  abort HTTP future后费用/工作保留，释放后原key恢复唯一Ready。单blocking
  thread实际排队至原期限后408、零源/制品副作用；共享池饱和在排队前拒绝，
  所有错误/drop/unwind/最后Bytes释放费用。真实操作失败及u64最大诊断保真。
- L2：本API build/write/read、原ApiError的查询失败/授权/协议消费者、原生build
  admission消费者、DTO、相关Integration；真实daemon HTTP/audit/TERM重启恢复
  原Ready。一次受影响strict/default、fmt/架构/正式文档/授权及原arm64 cross。
- 受测HEAD/源码/runner冻结，Cargo JSON实际程序SHA/inventory/终态/编译与
  测试wall记账。Rust1.98.1/GCC14.2.0/原musl，jobs2、8GiB和持久TMPDIR不变。
  不清盘/上云；ext4 Virtual Disk不当物理HDD，cross不当ARM64原生。
- HTTP/schema变更新结果替代该接口旧不可用结论；不使未改原生算法/矩阵和
  无关SDK结果失效。API错误抽取验证其直接消费者；不默认workspace/production。
  生命周期稳定组合仍须L3及双原生/互换、HDD、性能、故障、安全与长稳N。
