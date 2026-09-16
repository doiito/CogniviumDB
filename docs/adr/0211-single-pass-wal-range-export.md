# ADR-0211：单遍固定WAL范围导出与超大记录页

状态：Accepted for implementation

## 背景

ADR-0210已经固定复制身份、连续性、摘要链和本地不可变spool，但尚未定义如何从活动数据库取得一个不会漂移的WAL范围。
直接复制活动segment不成立：尾部可能未完成、retention可能并发推进、segment边界也不是复制包边界。先完整扫描一次计算manifest、
再扫描第二次写payload虽容易实现，却会把HDD读取和反序列化成本翻倍。

现有WAL允许单个payload最多64 MiB，而Raw v1最初的4 MiB page上限无法无损承载全部合法记录。复制不能因常见页目标较小而
静默缩小数据库已经承诺的WAL记录域，也不能把一条原子commit拆成多个看似独立的commit coverage。

## 决策

### 1. Engine持有一致性边界

导出入口只在Engine一致读屏障内取得以下冻结值：数据库generation、WAL head、retention anchor、lineage/source/term、seed digest、
last package digest以及期望`first_commit_seq`。屏障同时阻止retention越过本次范围；释放屏障前创建只读WAL namespace lease。
底层WAL crate不认识复制身份，也不自行锁Engine。

请求显式声明非空闭区间`[first,last]`、`max_package_bytes`和目标页大小。`last`不得大于屏障固定head；`first`不大于retention
anchor时稳定返回`REPLICA_RESEED_REQUIRED`。前一包head加一以外的起点、错误previous digest或term在任何payload I/O前拒绝。

### 2. WAL范围访问器

WAL crate增加provider-neutral只读范围访问器，复用现有完整namespace、manifest、segment摘要、frame CRC、物理ordinal和
DurableRecord校验。它仍扫描并验证被pin住的完整保留namespace，但只把请求闭区间交给导出器。完成后返回：实际首尾序号、
record count、固定WAL head、retention anchor和namespace/recovery-memory账本。

callback只能写私有staging，整个WAL扫描成功且回执精确覆盖请求区间之前不得发布。这样sealed segment摘要位于记录之后校验时，
早先交付的记录也不会被错误公开。超出head、已回收、缺口、重复、物理/逻辑序号不一致均使用稳定错误失败关闭。

### 3. 单遍Raw导出器

`replication-local`增加与接收`PackageWriter`分离的`RawPackageExporter`：

1. 以声明的`max_package_bytes`、manifest上限、allocation unit及emergency reserve完成容量准入，再创建私有staging；
2. 顺序接收已经验证的`(commit_seq, canonical DurableRecord bytes)`，只持有当前page buffer和页目录；
3. page达到目标大小前flush到payload，逐页计算共通CRC并增量计算payload BLAKE3；
4. WAL范围回执验证成功后，构造`ReplicationBatch`及package digest，再执行payload sync、manifest sync、staging目录sync、
   `RENAME_NOREPLACE`和父目录sync；
5. 任意错误、deadline、取消或unwind删除本次私有staging并释放容量，不影响已有包。

导出器不实现网络传输，不复用接收端“manifest先到达”的状态机。两者共享Raw record/page codec、发布器、完整reader与错误码，
但生命周期类型不同，避免为了接口表面统一而做两遍WAL扫描。

### 4. 页边界与大记录

默认目标page为64 KiB，允许配置范围16 KiB至4 MiB。普通记录只在record边界flush，不跨页。若单条canonical record超过目标页，
它独占一个oversize page；硬上限改为`64 MiB WAL payload + 16 B Raw record header`。这保持commit原子性和现有page coverage模型，
同时完整覆盖WAL合法payload。超过该上限说明WAL/复制格式合同漂移，返回稳定格式错误而不是截断。

page目录仍要求每页非空、commit连续、offset连续，整个batch的页数、payload bytes和manifest bytes有独立硬上限。接收端按manifest
长度分配单页buffer；默认64 KiB不意味着攻击者可以绕过64 MiB单页内存准入，receiver另需显式page-buffer预算。

### 5. Canonical DurableRecord

Engine adapter先让现有WAL层同时核对物理frame ordinal与反序列化后的`DurableRecord::commit_seq`，再用当前canonical serializer
生成复制record payload。package因此不依赖WAL v1/v2物理header、segment id或文件名。接收端在离线generation中反序列化、
复核commit sequence并通过正常WAL writer追加，不能把复制payload直接拼接进segment。

旧版本record若经当前模型规范化后产生不同字节是允许的，但相同冻结数据库、相同协议版本和相同范围必须产生相同package digest。
golden测试固定字段顺序、数字编码和x86-64/ARM64共同字节序。

## 模块细化

```text
crates/wal
└── range_visit.rs
    ├── range/pre-retention/head validation
    ├── filtered callback over fully verified scan
    └── WalRangeInspection

crates/replication-local
├── export.rs          # single-page buffer, range/order/byte limits
├── publication.rs     # shared sync + no-replace publication
├── format.rs          # whole-record Raw pages including oversize page
└── store.rs           # inventory/source/sink

src/replication
└── wal_export.rs      # Engine barrier, identity, DurableRecord canonicalization
```

所有文件继续遵守尽量不超过3,000行；publication从现有writer拆出后，接收与导出不得复制fsync/rename实现。

## 性能裁决

- 第一版保持同步、顺序、64 KiB buffer，使用已自检的共通CRC runtime dispatch；不新增自定义SIMD。
- 基准在持久目标盘对16/64/256 KiB和1/4 MiB页做相同payload、相同commit区间、相同durability的轮换对照，分别记录导出CPU、
  WAL物理/逻辑读取、spool写入、fsync、总wall和前台查询干扰。
- Raw是authority。LZ4 fast/Zstandard level 1只有在可压缩、混合和随机数据的完整writer+receiver+recovery组合门禁通过后才可选择；
  不能用压缩率或CPU-only结果替代HDD结果。
- `io_uring`和Direct I/O必须另有同步fallback；需在物理HDD与NVMe、queue depth 1/2/4、x86-64/ARM64分别证明P50/P95/P99
  收益，且短I/O、取消、fsync和故障注入语义完全相同。共享虚拟盘烟测不授权启用。

## 验收门禁

1. 空轮询、首包、多包、跨segment、current tail、checkpoint后anchor及已回收范围返回精确结果或稳定reseed错误。
2. 1 B、目标页边界、4 MiB、`64 MiB + 16 B`合法页以及再多1 B的拒绝边界；不得拆分一条commit。
3. WAL frame/segment/manifest损坏、物理与逻辑序号不一致、范围gap/overlap、head或anchor漂移均不发布包。
4. 每个create/write/sync/manifest/rename/parent-sync错误和unwind只留下旧完整包；容量与I/O reservation归零。
5. 相同冻结范围重复导出摘要相同；两个并发导出只有一个no-replace winner，loser完整验证后幂等成功。
6. 单遍导出账本证明每个WAL payload只交付一次，不以第二次scan隐藏内存或I/O成本。
7. 原生x86-64/ARM64互产互验package bytes、portable/hardware CRC和oversize page；模拟标签不算通过。
8. production E2E把至少三批导出包交给离线installer，重启后只读副本达到精确head并保持写栅栏。

## 未关闭范围

本ADR不实现离线generation installer、跨进程resume ledger、在线切换、网络transport、promotion或自动failover。范围导出完成后，
高可用需求仍为Partial。
