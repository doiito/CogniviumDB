# 查询 Wire 内存验证记录

## 结论

ADR-0180定义的`POST /v1/query`连续JSON wire buffer已实现。Engine最终结果和wire buffer使用同一
process retained-memory父池下两个独立child；编码先执行无输出精确计数，以
`2 × encoded_length + 256 B`保守上界预准入，再分配固定buffer并完成第二遍编码。成功buffer与
reservation由同一个不可复制owner持有，直到HTTP body、frame或收集后的最后`Bytes`释放。

当前状态为Partial：功能、失败原子性、配置和本地x86-64布局门禁已通过定向测试；正式持久30对CPU
报告尚待绑定实现提交执行，原生ARM64完整门禁也未关闭。该结论不覆盖其他HTTP endpoint、查询中间
集合、socket/TLS buffer、客户端复制、RSS/cgroup或物理HDD I/O。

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

执行方式见[测试策略](TESTING.md)。正式报告生成后必须在本节记录实现SHA、环境、P50/P95/P99和裁决，
不能用脏工作树调试结果代替。

## 开放门禁

1. 在原生x86-64与ARM64 runner执行相同golden、完整测试、production build及HTTP E2E；交叉编译和模拟
   器不能替代原生结果。
2. 增加请求取消与进程级unwind的body-owner释放验证，并纳入长期并发压力测试。
3. 逐一设计其他endpoint响应、socket/TLS及客户端复制的独立资源域；不得把query wire child外推为
   整个HTTP服务或RSS上限。
