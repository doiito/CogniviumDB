# Retention原生生命周期控制

嵌入式Rust现提供`Database::activate_retention_generation`和
`Database::rollback_retention_generation`。原生专项及0446后续默认并发132项
通过；0447后续实际HTTP读/写/build通过，见[调度验证](RETENTION_HTTP_DISPATCH_VERIFICATION.md)。
ADR-0448接入下述HTTP路径；0449已交付Rust SDK/MCP切换helper并通过专项L1/L2。
0450已交付Python同步/异步及TypeScript切换并通过[专项验证](RETENTION_LANGUAGE_SWITCH_VERIFICATION.md)。
0451已交付Go/Java显式CAS、严格请求持久化与实际TERM重放，见
[580不同用例专项](RETENTION_GO_JAVA_SWITCH_VERIFICATION.md)。五SDK/MCP已接线；
0452常规14项Retention组合门禁已接线并通过dev验证，见
[组合验证](RETENTION_CONTROL_CLIENT_GATE_VERIFICATION.md)；production批次L3仍待验收。
Rust/MCP见[客户端验证](RETENTION_SWITCH_CLIENT_VERIFICATION.md)。
尚未合主线或发布，完整生产验收仍开放，不能以单次HTTP通过关闭历史慢尾。
0453新增嵌入式Rust显式base-artifact scrub，不写WAL、不安装/修复/清fence；
用法见[代际完整校验](RETENTION_GENERATION_SCRUB.md)。21项新增合同通过，
相关L2两项失败未关闭，见[验证](RETENTION_GENERATION_SCRUB_VERIFICATION.md)。
0455～0458已补HTTP/五SDK/显式MCP scrub。0461新增下面两个原生批量
终态入口；原生专项L1/L2通过，见[最新验证](RETENTION_NATIVE_TERMINAL_VERIFICATION.md)。
0462新增有界只读回收计划及provider-neutral探测SPI，698不同case专项通过，
见[计划验证](RETENTION_RECLAMATION_PLAN_VERIFICATION.md)。0463已交付规划/回收/
Failed废弃HTTP三入口，[137不同用例专项](RETENTION_HTTP_RECLAMATION_VERIFICATION.md)
通过。0464 Rust SDK/MCP新规划/回收/废弃helper也已专项通过，见
[客户端指南](RETENTION_RECLAMATION_CLIENT.md)及
[161不同合同验证](RETENTION_RECLAMATION_CLIENT_VERIFICATION.md)；0465/0466已补
Python sync/async/TypeScript及Go/Java三helper，五SDK/MCP专项接线已齐全。
0467新增独立公开原生catch-up，持有并可推进真实实例，直接供激活/回滚消费，
另支持无WAL Active刷新；见[指南](RETENTION_NATIVE_CATCH_UP.md)及
[339不同合同验证](RETENTION_NATIVE_CATCH_UP_VERIFICATION.md)。HTTP/五SDK/MCP
追平入口、完整生产认证仍开放。

## 调用合同

宿主必须提供可信的system管理身份与`RetentionManageScope`；Rust结构不是
网络认证凭据。先用[登记](RETENTION_REGISTRATION_FAILURE.md)和
[构建](RETENTION_BUILD_READY.md)得到Ready代际，再显式激活。每个操作使用
独立幂等key，并保存请求、key和收据，不将构建与激活当成同一原子事务。

以下为已有`db`、可信`scope`、Ready收据及当前active观察值时的调用形态，
不是独立可执行示例：

```rust
use cogniviumdb::{Deadline, RetentionSwitchLimits, RetentionSwitchRequest};

let request = RetentionSwitchRequest {
    generation: ready.view().generation,
    expected_active: observed_active, // Option<u64>；首次激活显式None
    limits: RetentionSwitchLimits::default(), // 必须不超过服务端配置
};
let receipt = db.activate_retention_generation(
    "system", "retention-activate-001", &request, &scope, Deadline::unbounded(),
)?;
let original_outcome = receipt.view();
// 保留receipt owner至使用完成；该owner持有受治理响应费用。
```

回滚用相同请求类型调用`rollback_retention_generation`，目标必须为Retired，
`expected_active`必须为当前不同的非零代际。激活目标必须为Ready；None仅
表示“目前没有active”的CAS，不是跳过检查。JSON DTO也要求显式
`expected_active`（包括null），严格拒绝未知、重复、负数、非整数及溢出字段。

## HTTP调用

POST `/v1/retention/generations/{generation}/activate`与`/rollback`复用原生协议，
要求真正system作用域的`retention.manage`，不是普通writer/index_admin/operator。
generation只在路径；body为`RetentionSwitchBody`，不重复提供generation。
不接受query、provider/path/head/proof或额外字段。单个规范Idempotency-Key及
application/json必需；未知/重复字段或会舍入的u64输入拒绝。

首次Ready代1激活的wire形态（示意凭据不是可用密钥）：

```http
POST /v1/retention/generations/1/activate
Authorization: Bearer <system-management-token>
Idempotency-Key: retention-activate-001
Content-Type: application/json
X-Cognivium-Protocol-Version: 1

{"expected_active":null}
```

替换为Ready代2时用新的操作key和body `{"expected_active":1}`；代1成为Retired。
随后回滚代1使用 `/v1/retention/generations/1/rollback`、独立的新key及
`{"expected_active":2}`。不能将null当作“不关心当前active”；回滚null为400。
可选`limits`与Rust原生相同，缺省各字段不省略CAS。u64必须由精确整数客户端
编码；大整数不得先经过JavaScript Number，不能以字符串绕过服务端类型校验。

成功为200原操作Active收据、no-store及精确Content-Length，保留generation/
commit_seq/trace_id/idempotent_replay。HTTP读体、解析、blocking排队与成功编码
也消耗原期限。断连仅丢响应，不中止已经派发的WAL提交；原工作项仍持有费用。
失败保留稳定status/code/retryable，message固定脱敏、details为空，不提供伪造
的物理进展；`RETENTION_SWITCH_WORKER_FAILED`要求原键恢复。不要在408/503后
自动换key或盲目补偿；先按原恢复流程确认runtime，再恢复原请求/观察当前health。

## 工作、期限与并发

候选完整打开和历史校验在提交锁外进行。最终提交只接续已验证前缀之后的
suffix；最多64个提交，请求只能收紧。身份、原active或冻结记录变动返回
`RETENTION_SWITCH_CAS`，tail超额返回可重试`RETENTION_CATCH_UP_LIMIT`，
不会在锁内回退全量扫描或自动忙重试。64条是工作上限，不是P99时延保证。

请求默认30秒、1000万candidate、128GiB逻辑I/O、256GiB设备I/O、100万metadata
操作；这些是有限上限，不是预分配。请求不得扩大服务端open配置；较小服务端
需要显式收紧。caller绝对期限与请求期限取min，阶段之间不重置；同一次尝试
共用累计预算、设备观察域、父内存及每DB单昂贵操作permit。竞争不排队，
返回`RETENTION_OPERATION_BUSY`或短提交gate的`RETENTION_WRITE_BUSY`。

已验证前缀是绑定实例、artifact/config、authority chain、delta lineage、父
预算和期限的不透明线性能力，不可跨进程/跨实例复用。任何尝试失败即失效。
它不是Merkle磁盘健康证明；冷恢复与scrub仍必须验证实际声明字节。

## 收据与恢复

同key、同操作/目标/CAS/限制/可信身份返回原commit、trace与Active操作结果，
即使后来该代际已退休。重放在昂贵准入之前，不重新打开候选；原收据不表示
当前仍active或健康。请求语义漂移冲突，不应通过换key掩盖不确定提交。

WAL前失败不新增耐久切换；WAL开始后错误或unwind会fence数据库/runtime。
实际耐久记录、Catalog和候选coverage一致后才安装；安装失败要求恢复，不能
仅凭逻辑收据宣称runtime可用。遵循原恢复流程重开后，用原key恢复原结果。
旧读者保持原lease，旧大overlay在提交锁释放后析构，不等于物理artifact回收。

## 原生显式回收与失败废弃

使用`Database::reclaim_retention_generations`回收Retired，或独立的
`discard_failed_retention_generations`废弃Failed。必须由可信system管理
宿主提供scope；HTTP三入口见[网络用法](RETENTION_HTTP_RECLAMATION.md)，
五SDK/显式MCP新helper已专项接线，见[最新Go/Java验证](RETENTION_GO_JAVA_RECLAMATION_VERIFICATION.md)。
不是自动过期清理，也不会purge quarantine。

先从已有目录页revision或health.catalog_revision读取观察值，显式选择
1..256个严格递增、非零、唯一generation；不自动排序、跳过或替换集合。
以下假定已有db、可信scope和保存的observed_revision：

```rust
use cogniviumdb::{Deadline, RetentionReclaimRequest};

let request = RetentionReclaimRequest {
    generations: vec![1, 2], // 每一项必须Retired；不能含当前Active
    expected_catalog_revision: observed_revision,
    minimum_retired_commits: 1,
    limits: Default::default(),
};
let receipt = db.reclaim_retention_generations(
    "system", "retention-reclaim-001", &request, &scope, Deadline::unbounded(),
)?;
let logical = receipt.view();
let physical_this_attempt = receipt.progress();
```

`minimum_retired_commits`至少1，单位是durable commit数而非秒；物理隔离后的
墙钟保留策略仍独立管理。Failed用`RetentionDiscardFailedRequest`，字段为
generations/expected_catalog_revision/limits，没有Retired grace；bound/unbound可以同批。
任一状态/CAS/独立读pin/claim不合法，WAL前整批拒绝，不部分成功。释放读者
后可按原请求/原key重试，不盲目换key。限制只能收紧服务端配置，caller与
请求期限取min，并复用父费用/累计账本及单昂贵操作permit。

logical包含原操作kind/完整集合/Reclaimed/commit/trace/replay，不表示文件
已删除；原binding与failure仍保留。`progress()`记录本次quarantined数量、
bytes和physical_pending，重放为None而非编造零收据；`io()`提供本次实际
设备收据。保存原请求、scope语义、key与结果，同key重放先于目录CAS/状态/
昂贵准入，以有界原durable单点复核，后续目录改变或重启仍返回原逻辑结果。
receipt owner维持响应父费；不能以复制view替代宿主内存治理。

WAL前取消释放全部claims且不写提交；WAL开始后仍完成或fence。已知耐久
成功后到期可以留下physical_pending，启动/后台补偿恢复物理隔离，不重新
执行逻辑提交。若runtime已fence则要求恢复，不能凭逻辑状态宣称服务健康。

## 原生只读回收计划

`Database::plan_retention_reclamation`接受可信system管理scope，支持只读副本，
不需要幂等key、不写WAL/审计、不预留制品，不替代实际终态操作的重新检查。
以下假定已有db及可信scope：

```rust
use cogniviumdb::{Deadline, RetentionReclamationPlanRequest, RetentionTerminalKind};

let request = RetentionReclamationPlanRequest {
    operation: RetentionTerminalKind::ReclaimRetired,
    minimum_retired_commits: 1,
    ..Default::default()
};
let page = db.plan_retention_reclamation(
    "system", &request, &scope, Deadline::unbounded(),
)?;
let observation = page.view();
// observation.revision可用于构造后续显式CAS，但执行时可能已经失效。
// 仅自行选择Eligible项；计划不会自动执行或跳过Busy/GracePending等代际。
```

Failed规划显式设置DiscardFailed；minimum_retired_commits保持1，不对Failed
应用退休宽限。rows包含所有遇到的代际，用Eligible/Busy/GracePending/
IncompatibleLifecycle解释每项；不提供path/config或完整payload健康证明。
Eligible仅表示观察瞬间可用，读者可能随后进入；实际回收失败时不得盲目换key。

limit默认64、1..256，maximum_examined默认256、1..4096，maximum_output_bytes
默认32KiB、4..128KiB；输出帽也会降低实际页容量。limits只能收紧服务端，
caller/request共用原绝对期限和累计资源帽；page owner存活期间保持响应父费，
io()提供本次真实设备收据。无目标状态也返回相应行，不全历史复制后再分页。

续页将返回continuation完整序列化为JSON字符串传回请求，不自行拼token。
最多512字节；可信身份、operation、grace及首次observed_head均被绑定，
业务提交不推进该head。目录变化/重启/token篡改会冲突，应重新观察而非拼接
不同快照。计划revision/head不是当前健康认证，更不是可逃逸的删除claim。

## 仍待交付

独立公开catch-up、plan/回收/失败废弃五SDK/MCP helper、新production组合、
历史并发间歇根因、稳定生命周期L3、双原生/互换、物理HDD及30对/RSS/P99/长稳/安全认证
仍开放。内部候选suffix能力不等同独立公共catch-up API，也不等同生产认证。
