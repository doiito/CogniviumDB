# Agent Memory TTL Reaper首版验证记录

> 本记录保留ADR-0103首版逐对象提交与resident候选选择性能证据。当前生产事务合同已由
> [ADR-0351](adr/0351-atomic-idempotent-memory-ttl-batch.md)取代，最新实现与门禁见
> [Memory TTL原子批处理验证](MEMORY_TTL_ATOMIC_BATCH_VERIFICATION.md)。下文旧事件名、逐项提交和旧SDK状态
> 仅表示历史基线，不表示当前API行为。

## 范围与结论

本记录验证[ADR-0103](adr/0103-bounded-durable-memory-ttl-reaper.md)当时的租户级到期目录、有界维护API、逐对象strict durability、恢复、授权、跨语言契约与resident候选选择性能。设计、功能和基准实现分别为`b86b7d8`、`27f6817`、`e093b3a`。

首版功能曾证明：过期Working Memory在权威读路径立即不可见，并可由`memory.manage`调用转成版本化tombstone。当前实现不再逐项提交，而以显式key把一个tenant batch原子写入WAL，并产生`memory.ttl_batch_reap` audit与`memory.expiry_batch_committed` Outbox事件。到期目录仍不是第二份持久authority，启动、checkpoint、backup与恢复包均从已验证Memory记录确定性重建。

100k resident选择算法门禁通过，但本机块设备型号是Virtual Disk。该报告不计量当前原子batch的完整WAL sync；物理HDD batch吞吐、cold/warm持续sweep、1m/多tenant/其他到期分布、前台干扰和原生ARM64证据未完成，因此durable Memory、HDD、性能和跨架构组合需求继续保持`Partial`。

## 正确性与故障证据

- 请求默认值与unknown-field拒绝、future cutoff、空/超过4096字节cursor ID、0/1001 item和0/60001 ms边界失败关闭；显式Memory ID同样复用4096字节共通上限。
- `BTreeMap<(tenant, expires_at, memory_id), version>`按tenant前缀选择，最多物化`max_items+1`个不含content/text的候选；容量和字符串分配使用checked估算与可失败预留。
- create、续期、Working转其他kind、显式删除与TTL删除均由唯一apply路径更新目录；恢复完成后执行current map/目录双向等价验证，缺项或错误version按corruption拒绝。
- 首版选择后续期与双worker测试证明version/expiry复核边界；当前实现把选择和全量预验证都放入commit guard，并以同key并发重放保证只提交一个batch。
- 分页仍按`(expires_at,memory_id)`稳定exclusive cursor推进；当前每页是一个全有或全无事务，deadline只允许在WAL前拒绝，不再返回部分进度。
- fault-injection在WAL data sync前制造不确定性，live writer进入`WAL_RECOVERY_REQUIRED`；重启恢复后重试得到至多一次删除，目录归零且离线验证通过。
- checkpoint、recovery pack、backup/restore和普通restart保持tombstone不可见、历史snapshot可读与目录重建；当前单批audit/Outbox及typed replay由新验证记录覆盖。

`./scripts/test-publication-faults.sh`覆盖完整故障/进程/HTTP/WAL/backup矩阵；`./scripts/test-e2e.sh`在仓库`target/e2e-tmp`持久路径真实启动production服务，完成创建、到期、维护、指标、优雅停止、离线verify、重启不可见和audit/Outbox检查。测试没有用`/tmp`或tmpfs作为介质证据。

## API、授权与客户端契约

当前`POST /v1/memories/maintenance/reap-expired`要求`Idempotency-Key`并使用严格JSON：`cutoff`缺省只在首次调用解析为服务器当前时间，`max_items`为1～1000，`deadline_ms`为1～60000，`after`为不含tenant的exclusive cursor。响应包含batch/request/candidate身份、共享commit sequence、计数、继续cursor与typed replay标记。

新增`memory.manage`与read/write分离，operator或显式allow可调用，writer角色不能调用。handler参数顺序确保在解析body前鉴权；writer携带非法body仍返回403。结构门禁当前证明48个业务handler各有且仅有一个pre-body action。

当前OpenAPI、共享golden contract、Rust/Go/Java 8/Python/TypeScript helper和C ABI均已同步。`./scripts/check-client-sdk.sh`、五客户端真实production服务E2E和`./scripts/check-client-abi.sh`均通过；TTL helper的原子重放语义另由production服务E2E覆盖。

## 100k算法性能门禁

原始报告：[`performance-reports/2026-09-13-memory-ttl-selection-ab.json`](performance-reports/2026-09-13-memory-ttl-selection-ab.json)，SHA-256 `6c9dd7bc351c938db66d50b3ea11571efb5ab734df661e3069fac8c9dd95245a`。报告绑定clean code revision `e093b3a52eb39274ea11c195cb12b9d61acf9359`；用户未提交的`.gitignore`被明确排除，其他源码差异为false。

环境为x86-64、Linux 6.18.33.2 WSL2、`/dev/sdd1` ext4。`lsblk`报告`ROTA=1`但MODEL为`Virtual Disk`。fixture含100,000个current Working Memory，其中10,000个在七个timestamp到期；每种batch执行30对交替顺序样本。每个warm-up和timed结果均与全`HashMap`过滤、排序、截断完全一致。

| batch | 全扫描wall P95 | 目录wall P95 | wall比例 | 全扫描CPU P95 | 目录CPU P95 | CPU比例 |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 4,295,100 ns | 88 ns | 0.0020% | 4,296,150 ns | 89 ns | 0.0021% |
| 16 | 4,255,225 ns | 396 ns | 0.0093% | 4,259,100 ns | 413 ns | 0.0097% |
| 128 | 4,365,450 ns | 4,472 ns | 0.1024% | 4,366,700 ns | 4,750 ns | 0.1088% |
| 1000 | 4,626,200 ns | 49,940 ns | 1.0795% | 4,624,400 ns | 50,620 ns | 1.0946% |

四组wall与线程CPU P95均至少快5倍，配对bootstrap 95%区间也全部远离零。线程CPU使用`testkit::benchmark`共通严格`/proc/thread-self/schedstat`工具；两个arm分别批量到计时分辨率以上，再向上取整归一为ns/op。调度yield只包围CPU snapshot且位于wall范围外，批量差异与摊销限制写入原始报告。

计时矩阵的Linux进程physical read/write均为0，964次read call来自报告边界读取proc计数。这证明选择路径是resident CPU工作，不能推导WAL fsync、device service或物理HDD reaped/s。

## CRC、压缩、SIMD与I/O裁决

TTL tombstone继续使用现有strict WAL和Storage格式，没有新增压缩层或改变CRC多项式。本机共通CRC runtime在`auto`策略下选择`x86_pclmulqdq`，portable与hardware保持相同IEEE磁盘字节；ARM64必须由原生runner证明其capability、自检和互换。

候选目录已把1000项选择P95降到约50微秒；当前实现把一个batch合并为一次WAL提交，但本历史报告没有测量该路径的完整sync成本。现有证据不支持为resident选择增加手写SIMD，也不支持用压缩、Direct I/O或`io_uring`改变durability。后续物理HDD报告必须分开候选CPU、WAL data/metadata逻辑I/O、governor wait、device service、wall/CPU、reaped/s和写放大，只有跨x86-64/ARM64正确性与性能均通过才可改变默认。

## 已执行门禁

- `cargo test --workspace --all-targets`：完整workspace通过；需要独立持久介质的性能项保持显式ignored。
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`。
- `cargo build --workspace --all-targets --profile production`。
- `./scripts/check-client-sdk.sh`、`./scripts/test-client-sdk-e2e.sh`、`./scripts/check-client-abi.sh`。
- `./scripts/test-publication-faults.sh`与`./scripts/test-e2e.sh`。
- `./scripts/check-architecture.sh`与`./scripts/check-formal-docs.sh`；所有源码/正式文档单文件低于3,000行。

## 未关闭硬门禁

- 指定物理HDD的batch 1/16/128/1000 cold/warm、连续sweep、前台search+ingest+checkpoint+backup干扰P95/P99和写放大。
- 1m current、0/1/90%到期、1/1000 tenant、顺序/集中/随机expiry及超内存行为。
- 原生ARM64同一功能、故障、ABI、格式互换和性能报告；不能用x86-64交叉编译代替。
- 法规可证明物理擦除、legal hold、备份删除追踪与历史版本回收；TTL tombstone不宣称覆盖这些治理能力。
