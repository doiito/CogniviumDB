# Agent Memory TTL Reaper验证记录

## 范围与结论

本记录验证[ADR-0103](adr/0103-bounded-durable-memory-ttl-reaper.md)的租户级到期目录、有界维护API、逐对象strict durability、恢复、授权、跨语言契约与resident候选选择性能。设计、功能和基准实现分别为`b86b7d8`、`27f6817`、`e093b3a`。

功能闭环已完成：过期Working Memory在权威读路径立即不可见，并可由`memory.manage`调用转成版本化tombstone。每项删除独立追加并同步WAL，同时产生`memory.ttl_reap` audit与`memory.expired` Outbox事件。到期目录不是第二份持久authority，启动、checkpoint、backup与恢复包均从已验证Memory记录确定性重建。

100k resident算法门禁通过，但本机块设备型号是Virtual Disk。物理HDD逐项fsync吞吐、cold/warm持续sweep、1m/多tenant/其他到期分布、前台干扰和原生ARM64证据未完成；因此durable Memory、HDD、性能和跨架构组合需求继续保持`Partial`。

## 正确性与故障证据

- 请求默认值与unknown-field拒绝、future cutoff、空/超过4096字节cursor ID、0/1001 item和0/60001 ms边界失败关闭；显式Memory ID同样复用4096字节共通上限。
- `BTreeMap<(tenant, expires_at, memory_id), version>`按tenant前缀选择，最多物化`max_items+1`个不含content/text的候选；容量和字符串分配使用checked估算与可失败预留。
- create、续期、Working转其他kind、显式删除与TTL删除均由唯一apply路径更新目录；恢复完成后执行current map/目录双向等价验证，缺项或错误version按corruption拒绝。
- 选择后续期以锁内tenant/kind/deleted/version/expiry/cutoff复核跳过旧候选；两个worker竞争只提交一个tombstone、一个audit和一个Outbox事件。
- 分页按`(expires_at,memory_id)`稳定exclusive cursor推进。每项持久提交后才更新进度；deadline不打断WAL事务。调用失败不表示此前已提交项回滚，从无cursor重试可收敛。
- fault-injection在WAL data sync前制造不确定性，live writer进入`WAL_RECOVERY_REQUIRED`；重启恢复后重试得到至多一次删除，目录归零且离线验证通过。
- checkpoint、recovery pack、backup/restore和普通restart保持tombstone不可见、历史snapshot可读、目录重建以及audit/Outbox计数。

`./scripts/test-publication-faults.sh`覆盖完整故障/进程/HTTP/WAL/backup矩阵；`./scripts/test-e2e.sh`在仓库`target/e2e-tmp`持久路径真实启动production服务，完成创建、到期、维护、指标、优雅停止、离线verify、重启不可见和audit/Outbox检查。测试没有用`/tmp`或tmpfs作为介质证据。

## API、授权与客户端契约

`POST /v1/memories/maintenance/reap-expired`使用严格JSON：`cutoff`缺省固定为服务器当前时间，`max_items`为1～1000，`deadline_ms`为1～60000，`after`为不含tenant的exclusive cursor。响应区分scanned/reaped/concurrent skips、最后提交sequence、继续cursor与deadline exhausted。

新增`memory.manage`与read/write分离，operator或显式allow可调用，writer角色不能调用。handler参数顺序确保在解析body前鉴权；writer携带非法body仍返回403。结构门禁当前证明48个业务handler各有且仅有一个pre-body action。

OpenAPI、共享golden contract、Rust/Go/Java 8 raw helper和C ABI均已同步。C ABI minor为1.2，兼容追加operation 15；原1～14数值不变。`./scripts/check-client-sdk.sh`、真实production服务三客户端E2E和`./scripts/check-client-abi.sh`均通过；TTL helper的live进程语义由服务E2E覆盖，跨语言SDK E2E当前仍主要覆盖Memory search纵向切片。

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

候选目录已把1000项选择P95降到约50微秒，实际批量回收首先受每项WAL同步影响。当前证据不支持为该resident路径增加手写SIMD，也不支持用压缩、Direct I/O或`io_uring`改变逐项durability。后续物理HDD报告必须分开候选CPU、WAL data/metadata逻辑I/O、governor wait、device service、wall/CPU、reaped/s和写放大，只有跨x86-64/ARM64正确性与性能均通过才可改变默认。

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
