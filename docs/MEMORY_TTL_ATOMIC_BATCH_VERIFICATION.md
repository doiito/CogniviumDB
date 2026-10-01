# Memory TTL原子幂等批处理验证记录

## 范围与结论

本记录验证[ADR-0351](adr/0351-atomic-idempotent-memory-ttl-batch.md)的软件合同：每tenant请求一个原子WAL提交、
显式幂等身份、零候选耐久事实、typed恢复重放、全量WAL前预验证，以及Production Complete窗口账本接入。

该切片的软件实现与自动化门禁已完成。它没有关闭物理HDD吞吐、原生ARM64执行、24h/7d/30d长稳、真实断电或
法规物理擦除门禁；因此durable Memory、性能、跨架构与完整Production Complete profile的上层状态仍为`Partial`。

## 已实现合同

- `reap_expired_memories`要求tenant、显式idempotency key和有界请求；HTTP及Rust、Go、Java 8、Python、
  TypeScript客户端将该端点标为幂等mutation，FFI复用统一调用envelope。
- 候选在commit guard内从tenant前缀expiry目录按`(expires_at,memory_id)`冻结，最多物化`max_items+1`条元数据，
  不复制Memory正文。
- request digest绑定tenant及请求中`cutoff Some/None`、cursor、limit和deadline；candidate digest绑定实际cutoff及
  有序ID/version/expiry；batch ID再绑定tenant、key、两个摘要和next cursor。
- 首次请求无论零个或多个候选都只产生一个Integration WAL记录、一个commit sequence、一个audit和一个outbox。
  多个tombstone共享该sequence。
- 在线路径在WAL append前验证全部当前对象、expiry目录、open history、版本可递增性并预留历史容量；后部候选损坏时
  既不修改前部对象，也不追加WAL。恢复路径使用同一全量失败关闭验证器。
- 相同tenant/key/request返回原batch、摘要、计数、cursor和commit sequence，只改变`idempotent_replay`；请求漂移或
  与其他operation共享key返回conflict。typed receipt由WAL恢复，不依赖易失缓存。
- deadline只允许在WAL前拒绝整个batch；响应不产生部分成功。首次提交才增加candidate/reaped指标，重放不重复计数。
- audit action为`memory.ttl_batch_reap`，outbox type为`memory.expiry_batch_committed`；空batch允许空object ID列表。

## 正确性与恢复证据

定向全功能测试结果为11项通过、1项显式持久盘性能测试忽略，覆盖：

- 同一批三条Memory只使用两个TTL commit分页，前两条tombstone共享序位；tenant隔离、历史snapshot、checkpoint、
  backup/restore、普通重开和离线verify保持一致。
- 空候选也产生commit 1；进程内和重启后精确重放；同key改变`max_items`冲突且head不变。
- 两个并发worker使用同key只产生一个commit、audit和outbox，一个响应标记首次、另一个标记重放。
- 已续期对象在commit guard内重新选择后不会被旧候选删除。
- 构造第二候选version错误时，第一候选、history和expiry目录均保持逐字段不变；在线损坏状态在WAL前拒绝，重开head
  仍停在两个创建事务且没有TTL receipt。
- WAL data sync前的不确定性使live writer进入恢复要求；重开后同key重试收敛为至多一次删除并通过verify。
- HTTP先执行`memory.manage`授权；writer携带非法body返回403，已授权但缺少幂等header返回400且head不变。

真实production进程E2E在仓库持久目录运行，证明batch ID和两个64字符十六进制摘要shape、首次/即时/重启后typed replay、
同key请求漂移409、单批事件、tombstone重启不可见和最终离线verify。测试工作目录不位于`/tmp`或tmpfs。

## Production Complete接入

`WindowProgram`在每个TTL cadence为每tenant生成一个`MemoryExpiryBatch` mutation，不再按预期Memory条数制造可变提交。
默认首窗口执行4个业务bundle和2个Memory bundle后精确到head 20；第二个TTL到期窗口执行16个业务提交、4个Memory写入和
4个tenant batch后精确到head 44。首次执行与整窗重放都必须命中同一序位，重放后head仍为44。

worker使用耐久请求的`issued_unix_ms`作为cutoff，同key调用两次并核对batch ID、request/candidate摘要、commit sequence、
计数、cursor、零concurrent skip和重放标记。profile以输入速率、tenant数、cadence和`max_items`证明单cadence候选上界；
出现未计划next cursor时失败关闭，而不是偷偷增加提交。

## API与客户端证据

- OpenAPI声明必需`Idempotency-Key`、原子/零候选语义、typed响应及400/408/409/503边界。
- 共享端点清单和golden contract由Rust、Go、Java 8、Python与TypeScript共同消费。
- Python sync/async、TypeScript和Go测试验证helper实际发送幂等header并拒绝空key；Java helper使用显式key。
- C ABI operation保持原数值，TTL dispatch现在必须携带统一幂等key。
- 五SDK真实production服务E2E、C11/C++17头文件、symbol allowlist、shared/static consumer及ASan/UBSan门禁通过。

## 已执行门禁

- `cargo test --locked --lib --all-features memory_ttl -- --test-threads=1`。
- `cargo test --locked --offline --workspace --all-targets --all-features`；包括既有660场业务持久边界矩阵。
- `cargo clippy --locked --offline --workspace --all-targets --all-features -- -D warnings`。
- 使用Rust 1.98.1及`/usr/local/gcc-14.2.0`执行全workspace、all-target、all-feature production build。
- `./scripts/check-client-sdk.sh`、`./scripts/test-client-sdk-e2e.sh`和`./scripts/check-client-abi.sh`。
- 在仓库持久工作目录设置`TMPDIR`后执行`./scripts/test-e2e.sh`。
- `./scripts/check-architecture.sh`与`./scripts/check-formal-docs.sh`；所有源码和正式文档单文件不超过3,000行。
- `./scripts/check-arm64-cross.sh`使用`/base-devp/rust-builder-linux-musl-14.2.0`的GCC 14.2.0完成
  ARM64全workspace/all-target/all-feature交叉检查。

## 未关闭硬门禁

- 指定物理HDD上batch 0/1/16/128/1000候选的完整WAL sync、cold/warm连续sweep、前台查询/写入/备份干扰、
  P95/P99、device service、reaped/s和写放大。
- 1m规模、0/1/90%到期、1/1000 tenant、集中/随机expiry、超内存与长期债务界。
- 原生ARM64功能、故障、性能和x86-64双向制品互换；交叉编译不是原生执行证据。
- 硬件断电、真实ENOSPC/延迟写回，以及24h/7d/30d Production Complete运行。
- 法规可证明物理擦除、legal hold、备份删除追踪与历史版本物理回收；TTL tombstone不宣称覆盖这些能力。

该批处理没有引入新压缩、手写SIMD、Direct I/O或`io_uring`。候选选择仍是resident有序目录路径，WAL继续复用已验证的
CRC、容量治理和同步协议；任何I/O或硬件加速默认值变化都需要独立物理介质与双原生证据。
