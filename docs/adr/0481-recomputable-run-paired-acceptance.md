# ADR-0481：可重算Retention run的真实配对验收

- 日期：2026-10-11；状态：软件实现及L1/L2已验证，formal已执行但数值候选拒绝，N待执行
- 基线5c8abfb1；设计提交184e60f7；实现提交8b7879ec
- formal冻结源码提交f281ffea
- 承接ADR-0480软件正确性，不复用0479 trace推算收益

## 目标与候选冻结

本单元只回答一个问题：在最终发布策略同为Immediate时，显式
Recomputable中间run是否相对默认Durable产生可重复的真实Engine收益，且不
改变source、最终八文件、查询结果、资源帽或最终耐久。两臂固定为：

- `durable`：`build_sync_participants=None`，
  `build_recomputable_sort_runs=false`；
- `recomputable`：`build_sync_participants=None`，
  `build_recomputable_sort_runs=true`。

不得同时启用Batched4，不和0478的发布策略因素混合。复用0478三类固定
输入及规模：非零head空四表、8组linked resident、32组linked external；
external两臂同样把共享sort policy的`maximum_records_per_run`设为2。每臂
从同一个已关闭且checkpoint/verify完成的baseline做持久复制，全新独立进程
执行公开`build_retention_generation`、最终Store发布/重开、Ready WAL、四表
查询、同key replay和`Database::verify`。复制/同步、输入检查及结果复核不计入
build wall并单独记账；不使用`/tmp`、tmpfs、drop_caches或全局sync。

Smoke为三case各1对、6个actor；formal为各30对、180个actor，偶数对按
Durable→Recomputable、奇数对反序。原请求30秒deadline、全部容量/内存/I/O/
candidate帽和父actor 120秒工具守护保持；后者不延长产品deadline。任何
actor失败立即保留partial journal、stdout/stderr、目录及terminal，系列
`complete=false`；不得删除样本、改shape/fan-in/期限、增加轮次或自动重跑。

## Provider-neutral物理观察

仅从配置推断skip不足以作为实际执行证据。本单元在`retention-runtime`
构建合同增加固定宽、provider-neutral的`RetentionBuildPhysicalObservation`：
中间run created/verified/removed、scratch file/directory sync、明确跳过的
recomputable sync、workspace created/removed/parent-sync、owner marker及
scratch live文件/字节峰值。所有累加使用checked算术，未知Provider返回
`None`而不是伪零。

Paged normalizer只在四表build收据与冻结计划都已复核后聚合观察值，并把它
随`RetentionPublicationProof`交给Engine。`BuildSession`把成功的单次物理观察
放入`RetentionBuildProgress`；Replay仍为`None`。该字段不进入耐久逻辑收据、
请求摘要、Catalog、Manifest、HTTP/OpenAPI/SDK wire或format，内部序列化明确
跳过，避免以一次执行指标改变幂等响应。失败在生成完整proof前不伪造完整
观察。其他Provider不依赖External Sort类型，未来可复用同一通用计数合同。

精确oracle：empty/resident两臂全部run/sync/skip均为0。external每臂四表、
每表17个run：两臂均created=verified=68、removed=64、workspace/owner=4；
Durable `scratch_file_sync_calls=72`且skip=0，Recomputable file sync=4且
skip=68；显式directory sync=8、cleanup parent sync=4。两臂数据读写、run
布局和live上界相同。Device I/O账本除metadata
外逐字段相同；Durable的metadata operation必须恰比Recomputable多68，不能
把其他I/O漂移藏成收益。若实际规划变化，工具失败而不是更新期望值追绿。

## 输出身份、内存与系统压力

两臂必须逐项相同：input head、请求、authority head/source digest、Manifest
及八文件名/长度/摘要、FullArtifact验证、query witness、Ready除
`publication_digest`外的字段、数据I/O字节/调用、父内存limit/peak/结束used。
Recomputable进入run-chain摘要，故`publication_digest`预期不同；两边各自被
最终重开和`Database::verify`证明，不能强行要求摘要相同或从比较中删除。

每个actor保存PID、wall、VmRSS/VmHWM、`/proc/self/io`差值、Device I/O和
物理观察。VmHWM是整个新进程高水位，不冒充纯build增量。父系列保存规定的
Rust/GCC、kernel/CPU/mount/block topology、actual Cargo artifact/profile/
features/SHA、源码revision/dirty状态，并在每臂前后记录Linux I/O PSI。
正式启动前要求持久文件系统、普通production profile、干净冻结提交和
`/proc/pressure/io full avg60 <= 5%`；系列中超过该阈值不丢样，记录后使
本机数值资格失败。非独占Virtual Disk无论数值如何都令
`default_eligible=false`。

## 数值裁决

离线工具使用有界JSONL、拒绝重复JSON key/多余字段/PID复用/顺序漂移/不完整
series，并独立重算P50/P95/P99和固定2000次配对bootstrap均值变化95%区间。

- external主效果：Recomputable相对Durable的wall均值变化区间上界<0，且
  P95不回退；
- empty/resident无run控制：均值变化区间上界≤+3%，P95回退≤5%；
- 三case父内存计划/峰值相同、结束used=0；Recomputable的VmHWM P95不得高于
  Durable超过4 MiB；
- 全部正确性、物理计数、Device I/O差分、系统压力和artifact证据必须通过。

上述门槛只决定本机软件候选是否值得进入目标硬件复测。工具始终输出
`default_eligible=false`；共享Virtual Disk通过也不能切换默认。数值失败
保留默认Durable，不调bootstrap seed、阈值或case。RSS门槛的4 MiB是进程
采样噪声上限，不取代后续cgroup/规模RSS硬门禁。

## Formal裁决

冻结提交`f281ffea`以普通production profile生成干净lib-test程序，实际
`opt-level=3`、`debug_assertions=false`、Rust/Cargo 1.98.1，程序SHA-256为
`39a8f3848e54a6bcf8f400cff5242dd51d597405ade474acd2f4b75df2906533`。
三类各30对共180个不同PID全部退出0，series为185帧、`complete=true`，
Rust runner用时141.15秒；公开build、最终重开、八文件、查询、replay、
FullArtifact和`Database::verify`全部通过。external 30次均精确观察到
Durable/Recomputable file sync 72/4、skip 0/68、metadata operation
1555/1487，其他物理计数与数据I/O相同。

external的P50由1.864888102秒降至0.609942603秒，P95由2.174704003秒降至
0.765585199秒；配对均值相对变化95%区间为[-69.33%, -64.96%]，主效果门槛
通过。empty控制的区间上界为+34.26%、P95回退18.80%；resident控制的区间
上界为+28.72%、P95回退5.90%，均未通过冻结的无run回归门槛。三类VmHWM
P95均通过4 MiB噪声门槛，但`I/O PSI full avg60`由启动前0.00%升至最高
30.60%，故`io_pressure_eligible=false`。严格离线工具以退出码2输出
`numeric_candidate_pass=false`和`default_eligible=false`；这是有效但被拒绝
的正式结果，不自动重跑、不删除样本，也不将external的显著收益外推为默认
资格。逐样本结果见
[固定证据](../evidence/retention-recomputable-paired-0481.json)。

## 模块与验证调度

实现保持模块化：通用观察类型在`retention-runtime/build_contract.rs`；Paged
checked聚合在factory normalizer；Engine只在build progress透传；新测量作为
`paired_perf`下独立Recomputable actor/series，复用既有fixture/copy/query
验证，不修改0478原arm/config/series语义；新离线裁决器复用共通分布、区间
与Cargo artifact检查。所有文件继续≤3000行，不向`engine.rs`增加逻辑。

L1先覆盖checked聚合、未知/Replay为None、成功progress透传、内部序列化不泄漏、
三case/两臂/顺序/计数、PSI解析及离线全部反例，再跑真实六臂smoke。功能
稳定后一次受影响retention-runtime、retention-paged、Engine build/CLI直接
消费者L2、严格Clippy、原ARM64 cross及静态门禁；旧0478工具合同只做防回归，
不重跑180臂、全SDK/26E2E或完整workspace。冻结干净production artifact后
才执行一次formal 180臂并离线裁决。

本机formal已执行但因控制组和PSI门槛被拒绝。仍需目标物理HDD
cold/warm/mixed、独占主机、原生x86-64与ARM64、
双向互产互读、规模/RSS/P99、前台干扰、设备断电、完整最终发布故障、安全/
fuzz/长稳及全L3/N。完成前默认保持Durable，`execution_ready=false`；不专门
清盘、上云、合主线或发布，原完整产品目标不缩减。
