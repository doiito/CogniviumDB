# 查询 Wire 内存验证记录

## 结论

ADR-0180定义的`POST /v1/query`连续JSON wire buffer已实现。Engine最终结果和wire buffer使用同一
process retained-memory父池下两个独立child；编码先执行无输出精确计数，以
`2 × encoded_length + 256 B`保守上界预准入，再分配固定buffer并完成第二遍编码。成功buffer与
reservation由同一个不可复制owner持有，直到HTTP body、frame或收集后的最后`Bytes`释放。

当前状态为Partial：功能、失败原子性、配置、本地原生x86-64、完整workspace/all-targets/all-features、
production build、持久HTTP E2E和绑定实现提交的持久30对CPU报告已通过；原生ARM64完整门禁仍未关闭。
该结论不覆盖其他HTTP endpoint、查询中间集合、socket/TLS buffer、客户端复制、RSS/cgroup或物理HDD
I/O。

## 实现边界

- `ResourceGovernorConfig.query_wire_memory_hard_bytes`默认256 MiB，必须为正且不超过process父池；
- 服务CLI和环境变量分别为`--query-wire-memory-bytes`与
  `COGNIVIUM_QUERY_WIRE_MEMORY_BYTES`，非法配置在创建数据库目录前失败；
- 首遍serializer只计数、不保存输出；上界算术溢出、child或父池不足均在buffer allocation前拒绝；
- 第二遍只写入已分配slice，容量超出两倍策略、写入溢出或两遍长度漂移均作为contract failure失败关闭；
- 成功响应保持`application/json`、协议版本header和精确`Content-Length`；wire拒绝返回可重试
  503/`QUERY_WIRE_MEMORY`，小型错误envelope不递归使用已拒绝child；
- metrics公开child `used/peak/limit`、admissions/rejections、encoded responses/bytes以及
  allocation/serialization/contract failures，且不包含tenant、查询文本或payload标签。

## 自动化证据

- `engine::query_wire::tests`验证精确字节、最后clone owner、1-byte-short、重试、两遍漂移、算术溢出
  及x86-64/ARM64相同的容量golden；
- `engine::resource_governor_tests::invalid_query_wire_memory_fails_before_creating_the_database_directory`
  验证零值和超过父池均不创建目录；
- `api::tests::query_wire_body_is_exact_and_owns_memory_until_last_bytes_drop`验证协议header、客户端解码、
  handler返回后及body收集后的所有权，并证明wire建立后Engine result额度已经释放；
- `api::tests::query_wire_rejection_releases_engine_result_and_is_retryable`验证稳定503、无部分成功和两域归零；
- `api::tests::concurrent_query_bodies_share_limit_and_retry_after_owner_drop`验证两个单独可成功的body共享
  child hard limit，竞争拒绝后不破坏首个owner，释放后可重试；
- workspace/all-targets/all-features、strict Clippy、production build、3,000行架构、正式文档、HTTP E2E
  和双原生架构仍按统一发布脚本执行。

## 性能门禁

ignored benchmark固定4,096行query-shaped响应和384 B/行payload，交替执行30对direct
`serde_json::to_vec`与governed两遍编码。每个样本核对wire digest、encoded bytes、child/process峰值及
最后owner释放归零；报告必须写入持久非tmpfs目录并绑定已提交实现SHA。

组合门禁要求governed/direct P95不超过2.75倍，且P95绝对增量不超过每个encoded byte 10 ns。计时
只覆盖CPU驻留JSON序列化和连续buffer allocation；数据库查询、storage I/O、HTTP framing、socket/TLS、
传输、digest及报告I/O均排除，因此即使报告目录位于HDD，也不得把结果表述为HDD性能认证。

执行方式见[测试策略](TESTING.md)。正式报告位于
[`performance-reports/2026-09-15-query-wire-memory/x86-64-persistent-ext4.json`](performance-reports/2026-09-15-query-wire-memory/x86-64-persistent-ext4.json)，
绑定实现`a5b3afce61ca891cdc7d905c42ca56fd7cdb46e0`。环境为`/dev/sdd1`上的持久ext4，块设备报告
为非独占Virtual Disk；`physical_hdd_certified=false`。

2,363,635 B wire上，direct P50/P95/P99为880,500/1,585,200/2,347,100 ns，governed为
1,938,800/3,266,200/3,394,600 ns；P95比值2.0604，按encoded byte向上取整的P95绝对增量为
1 ns/B，两项均通过2.75倍与10 ns/B组合门禁。governed retained为2,363,891 B，child/process peak
均为4,727,526 B，所有样本digest一致且drop后两级used归零。配对均值相对变化为+117.04%，95%
bootstrap区间为+110.95%至+122.36%，与额外一次完整JSON遍历的安全策略一致。schedstat约4 ms量子
导致大量零样本，故保留原始CPU计数但不据此作细粒度结论。

## 开放门禁

1. 在原生x86-64与ARM64 runner执行相同golden、完整测试、production build及HTTP E2E；交叉编译和模拟
   器不能替代原生结果。
2. 增加请求取消与进程级unwind的body-owner释放验证，并纳入长期并发压力测试。
3. 逐一设计其他endpoint响应、socket/TLS及客户端复制的独立资源域；不得把query wire child外推为
   整个HTTP服务或RSS上限。
