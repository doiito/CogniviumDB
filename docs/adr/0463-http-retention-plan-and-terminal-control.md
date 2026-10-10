# ADR-0463：Retention规划与显式终态HTTP控制

- 日期：2026-10-11；状态：HTTP单元实施并通过专项L1/L2，完整产品未验收
- 基线：8d28cc21；原始完整方案/ADR-0387及生产硬门禁不缩减

## 计划及影响

0461/0462已交付原生终态与只读规划。本单元先设计、证明旧真实router缺少
三入口，再实施网络接线、严格合同和真实普通daemon E2E。五SDK/显式MCP
随后按受影响语言模块接入，不把HTTP通过当完整生命周期/全客户端完成。
独立公开catch-up、原paged慢尾根因、稳定L3/全部N仍开放。

新增POST /v1/retention/reclamation-plan、/v1/retention/reclaim及
/v1/retention/discard-failed。不接收query、路径generation、tenant/provider/
digest/path/head等附加控制；只能真正system的retention.manage。身份抽取在
任何headers/body解析或poll之前；普通owner/writer/read/index/replica及显式
deny跨租户全部拒绝。规划也需管理身份，不扩大只读角色权限。

复用现有严格provider-neutral原生请求DTO及read_body：唯一JSON Content-Type、
服务max_body与既有64KiB+512字节合同帽取min、先支付输入工作费、未知/重复字段及不精确
u64拒绝。先解析才能得知请求期限，但从handler开始计时，读体/解析/排队/
原生工作/成功编码消耗同一个绝对deadline，不阶段重置、不后台自动重试。

## 规划合同

body为RetentionReclamationPlanRequest，operation必须显式给出；默认页64、
扫描256、32KiB输出，保留原最大256/4096/128KiB及512字节token。任何
Idempotency-Key（包括空/重复）拒绝，因为每次都是新观察而非可重放写。
200 body与原生plan相同，不增加全历史/health/物理能力。传回完整continuation
JSON字符串；身份/策略/首次head/目录epoch-revision仍由原生认证，不网络重造。
成功编码用request.maximum_output_bytes和原deadline；page与最终Bytes分别
支付父费，释放page后输出仍持费。支持只读副本，不获得昂贵build permit。

## 两个终态写合同

body分别为RetentionReclaimRequest、RetentionDiscardFailedRequest，完整有序
1..256集合及非零目录CAS必需，Retired grace至少1。恰好一个规范幂等键，
沿用512字节规则。不能排序/去重/只提交Eligible子集或自动换key/重试。

新增公共RetentionTerminalHttpResponse<R=RetentionTerminalResponse>，严格
嵌套JSON：receipt为完整原耐久逻辑收据，physical_progress为本次
Option<RetentionTerminalProgress>。不flatten、不克隆原Vec/trace做响应；
借用receipt编码，原生Receipt的Serialize继续只编码原逻辑，持久格式不变。
物理进展DTO移至control API共通模块并补Deserialize，保留现有根导出路径；
不是复制两个同名结构。fresh进展是实际quarantined/quarantined_bytes/
physical_pending，重放严格null，不把重放当前目录/恢复进展混入原收据。

成功200/JSON/no-store/精确Content-Length；最多8KiB，最大256项u64+128字节
trace及最大计数编码测试证明界限，实际encode_retention_read继续硬限并付费。
只暴露逻辑与数量，不泄漏路径/摘要/config。断连丢响应不撤销已派发WAL；
原key重放先于CAS/状态/昂贵准入。到期/编码失败可能在提交后，须原key恢复，
不把HTTP错误当作“未提交”。物理pending不是删除完成，禁止隐式purge。

## 共享调度、诊断与模块

HTTP新增plan.rs及terminal.rs，各自只负责合同接线，调用原Database入口。
继续dispatch::run，输入费/8192派发费由实际queued/executing worker持有，
不随HTTP future取消释放。规划/终态工作均spawn_blocking，不阻塞async执行器。

worker整个原生调用及成功编码catch_unwind。计划panic为有限可重试
RETENTION_PLAN_WORKER_FAILED；终态panic为RecoveryRequired
RETENTION_TERMINAL_WORKER_FAILED，提示原key恢复，绝不补偿/清fence。
复用failure::encode及已有4096固定slice、派发预付owner，固定脱敏message、
details={}，保留原status/code/retryable；编码失败静态有限fallback。
未知物理适配器unsupported仍失败关闭，不伪造Eligible或physical进展。

将scrub已有dispatch错误的no-store/精确length处理抽为failure共通函数，
原scrub分支原样复用；新handler用该函数处理有限预派发输入/准入/Join错误。
这些边界只含已知固定输入诊断；provider路径错误必须经worker脱敏合同。
不改通用ApiError分类、不修改旧build/switch/读接口响应语义。
各生产/测试/进程模块分开，每个源文件<3000行，engine.rs不承载新HTTP算法。

## 验证卡与证据失效范围

L1：旧router真实请求不是200的缺失反例；DTO最大编码/严格嵌套及null重放；
三入口授权在UnreadBody之前，401/403/显式deny/真system管理；GET不触发动作；
query/未知重复/非精确整数/集合顺序/零CAS/grace/帽/body/key/Content-Type拒绝。
真实Retired/Failed有绑定及无绑定、grace、跨Store读pin Busy后释放、原active
不变，真实WAL/审计单次、原key同结果/语义漂移冲突、response Bytes费用寿命。
计划分页/冻结head/token策略或身份/重启冲突/文件WAL审计零变化/输出帽；
物理manifest错误脱敏且不误标Eligible。原生已覆盖路径不复制第二套算法测试。

调度测试：三入口慢body及真实blocking queue消费原期限，拒绝不做设备工作；
有限父池满时请求拒绝，HTTP abort后queued worker继续持费到实际退出；
终态真实storage prepared pause证明live可响应及abort后原key确认提交。
计划实际metadata等待证明async live与断连后费用不早释放，不猜claim可用性。
两写入口WAL注入Error/PanicHTTP脱敏、fence/原恢复重放由现有fault点验证。

L2：受影响control API完整、HTTP retention整个非process模块（含scrub及共通
failure/dispatch直接消费者）、原生terminal/plan直接合同，严格root/API
all-target/all-feature/default/原ARM64 cross/架构/正式文档/格式。共通物理
锁/WAL/分页算法未改，不重跑0462未变Local/paged全库或全Engine/workspace。
只搬纯DTO类型不抹除原0462生产证据，但本轮原生相关消费者实际执行。

新增一个普通daemon生命周期组合case：真实HTTPplan/reclaim/discard、两操作
原key同请求TERM重启重放、规划旧token重启冲突、权限/审计/原active/物理
隔离。进入closed inventory 18→19，与现有同一source-bound普通daemon绑定；
同步门禁工具反例和runner，不降低原样本数。本L2实际新case及旧build/switch/
scrub三HTTP，共4；全19/全SDK/production稳定L3，不能将inventory当执行。

沿用Rust1.98.1/GCC14.2.0/原交叉链、jobs2/incremental0、持久ext4 TMPDIR及
8GiB保护。冻结候选源码/runner直到具体handle终态，失败保留只续受影响项；
不延长期限/资源帽/并发/样本，不专门清盘、不上云。cross不是ARM64原生，
Virtual Disk不是物理HDD，不将软件通过冒充性能/安全/真实长稳认证。

首轮f557f332：DTO2通过；root测试编译因新夹具引用私有state/test_config及
兄弟测试helper而拒绝（E0603/E0616）。不改变生产可见性：复用已有
reopen_readonly，真实binding→独立Store pin抽至共通cfg(test) fixture（原生
plan也复用），HTTP已有error helper只开放给同级测试。该测试接线修正后先
续root原缺失反例/新增合同/strict，已通过且未变DTO2不重复当新增成绩。

## 实施结果

最终661e82ea冻结验收通过：137不同case（18新/119相关），HTTP67/原生
terminal13/plan7/API28/tool18及四普通daemon HTTP；ignored1不计。旧三404
及首轮私有测试引用编译失败保留；strict/default/原cross/static通过。新
普通daemon组合真实TERM重放两操作原逻辑收据、null物理进展与旧token409。
见[使用合同](../RETENTION_HTTP_RECLAMATION.md)及
[验证](../RETENTION_HTTP_RECLAMATION_VERIFICATION.md)。后续五SDK/MCP、
独立catch-up及原全部L3/N继续推进，不将本单元当完整生命周期生产认证。
