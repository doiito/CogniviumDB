# ADR-0217：崩溃可恢复的复制下载暂存与原子发布

状态：Accepted；按本设计实现与故障认证

实现状态（2026-09-16）：可恢复sink、HTTP剩余页编排、暂存治理和25个耐久边界的Error/panic/独立exit共75-case已交付；503、短body超时、
404回收竞态保持断点且可恢复，64 MiB最大原子record完成中断重开。独立TCP reset、物理HDD 30对性能矩阵和原生双架构互换仍是发布硬门禁。

## 背景

ADR-0216 已交付受治理来源 HTTP 接口和严格传输客户端，但现有本地 `PackageWriter` 是进程内事务：随机 `.stage-*` 在 Drop 时删除，
不能作为网络中断或进程退出后的恢复权威。简单保留随机目录会失去所有权、容量、年龄和数量边界；每次重下完整 64 GiB package 又会放大
HDD 写入、恢复时间和网络流量。

本设计只负责把一个已经严格验证的远端 manifest 逐页变成本地不可变 package。它不安装 receiver generation、不提交 acknowledgement，
也不把下载完成等同于副本可提升。

## 决策

### 1. 命名空间与单写者

`LocalPackageStore` 在 replication root 下使用独立 `downloads/`，不把未完成状态混入 `packages/`：

```text
replication/
  DOWNLOAD-LOCK                 # 稳定inode，永不在正常流程中unlink
  downloads/
    d-<64位小写blake3>/
      MANIFEST.json             # 远端canonical manifest精确字节
      PAYLOAD.bin               # 只允许顺序追加
      LEDGER.json               # 自校验的最后耐久页边界
  packages/
    p-<digest>/                 # 已发布不可变package，仅manifest+payload
```

打开 resumable writer 前以 non-blocking advisory lock 获取 `DOWNLOAD-LOCK`，并在 writer 整个生命周期持有。稳定锁文件不得删除，防止旧 inode
持有者与新 inode 持有者同时成为 owner。版本1只允许每个 store 一个活跃下载写者；复制链本来必须按 commit 顺序，这避免 HDD seek 抖动，
后续并行预取必须以性能与连续性证明单独升级格式。

目录名只由已验证 package digest 导出，不接受远端路径。所有成员以 no-follow regular-file/real-directory规则打开；未知、符号链接或特殊项失败关闭。

### 2. Ledger v1

`LEDGER.json` 使用有界 envelope，payload 包含：format version、完整 package digest、manifest BLAKE3、verified pages、persisted bytes、已耐久前缀
BLAKE3、created/updated wall time。envelope canonical digest覆盖全部字段。字段必须同时满足 manifest 页边界：页数不越界、persisted bytes等于前N页
encoded长度之和、前缀摘要等于实际文件字节。

wall time只用于保守清理，不能证明顺序或新鲜度；时间回拨时不删除。数量、单项字节、总暂存字节和最大年龄均是配置硬上限。清理只处理能由本格式
完整识别、未被当前锁 owner 使用且超过年龄的私有目录；任何未知项使自动清理失败关闭，不做猜测性删除。

### 3. 创建、写页与恢复顺序

首次创建顺序：容量预准入完整 package上界 → 私有目录 create-new → canonical manifest create-new/write/sync → 空 payload create-new/sync →
初始 ledger create-new/write/sync → staging directory sync → downloads directory sync。任何失败均不能让半初始化目录被当作可恢复状态。

每页只接受 manifest 中 `verified_pages` 指向的精确 descriptor：

1. 在写盘前由现有 decoder 验证 codec、decoded CRC、record coverage；
2. 顺序追加 encoded bytes，更新前缀 BLAKE3；
3. sync payload；
4. 以 `LEDGER.next` create-new/write/sync，原子 replace `LEDGER.json`，sync staging directory；
5. 只有第4步完成后 `verified_pages()` 才前移。

进程在 payload sync 后、ledger replace 前退出时，重开以 ledger 为权威，把额外尾部截断并 sync，绝不猜测该页完成。这样恢复最多重传一页，且不会
把未证明尾部提升为进度。

### 4. 重开验证

重开不信任裸计数。它重新验证目录/成员、manifest字节摘要和canonical package digest，读取并验证ledger envelope，核对payload文件长度，然后从第0页
依次读取已完成页：decoder重算decoded CRC/record coverage，BLAKE3重算encoded前缀。任何不一致隔离为显式损坏，不能静默清零后重新下载。

重验是重启冷路径，允许 O(已完成字节) 顺序读；这对HDD比随机页摘要抽查更可预测，也满足“已完成页必须重新证明”。正常续写只保持增量 hasher和
单页buffer，不把完整payload载入内存。

### 5. 完成与发布

完成时要求页数、payload长度、payload BLAKE3均与manifest一致。随后执行：payload最终sync → 删除`LEDGER.json`及临时ledger → sync staging目录 →
将 `downloads/d-<digest>` 以 no-replace rename 为 `packages/p-<digest>` → sync packages目录 → sync downloads目录。由于两个目录位于同一 replication
root/filesystem，不复制payload，不产生第二份64 GiB写流。

若目标已存在，必须完整 verify 且manifest逐字段相同，随后删除私有下载目录并sync；digest碰撞失败关闭。若在删除ledger后、rename前退出，重开把
“仅含完整manifest+payload且全量verify通过”的 finalize-ready 目录作为唯一可协调状态并重试发布；不完整则报告需要人工隔离，不回退成可续写ledger。

### 6. 容量、内存与HDD策略

首次下载对完整输出做设备容量准入；重开按尚未分配的保守上界重新准入，已有文件不重复计入未来写permit。每次只有一个 encoded page和codec session
进入内存，ledger/manifest有独立字节上限。页写保持 buffered sequential I/O；每页 durability会产生fsync成本，因此物理HDD门禁必须报告page size
16/64/256 KiB及1/4/16 MiB、网络中断率、重传字节、fsync P95/P99和前台写干扰。不得在没有30对消融和恢复正确性证据时启用Direct I/O、
`io_uring`或自定义SIMD路径。

### 7. 模块划分

```text
crates/replication-local/src/download/mod.rs       # public resumable writer facade
crates/replication-local/src/download/ledger.rs    # bounded v1 envelope与canonical digest
crates/replication-local/src/download/recovery.rs  # 冷启动重验/尾部协调
crates/replication-local/src/download/publish.rs   # finalize-ready/no-replace发布
crates/replication-http/src/mirror.rs               # async逐页编排，不拥有磁盘格式
```

任何文件保持小于3,000行。本地模块不依赖HTTP；网络模块只通过公开 resumable writer能力写入，不复制本地路径、sync或ledger协议。

## 验收门禁

1. 首次创建及每页 payload write/sync、ledger create/write/sync/replace/dir sync、最终删除/rename/双目录sync均有错误、panic和独立进程exit矩阵。
2. 每页边界前后退出后，重开只返回已重新验证的耐久页数；payload超前被截断，ledger超前/摘要错误失败关闭。
3. Raw/LZ4/Zstandard、低熵/高熵、64 MiB原子record和多页package经中断重试后逐字节等同来源，并能由受管receiver安装查询。
4. 同package并发writer只有一个owner；不同package仍按链顺序；未知项、symlink、special file、超数量/年龄/容量均安全拒绝或按规则清理。
5. 最后一页、ledger删除、rename及目录sync不确定性重开只得到可续传、finalize-ready或完整已发布三种状态。
6. HTTP短body、超时、连接重置、503重试与来源确认回收竞态不产生成功但损坏的package；已发布后才允许外部安装流程继续。
7. x86-64与ARM64原生 producer/consumer 互换相同manifest、ledger与payload；交叉编译不替代运行认证。
8. 物理HDD门禁完成前保持Production Preview，不使用tmpfs结果宣称存储性能。

## 未关闭范围

receiver在线generation切换、自动确认、promotion/fencing、并行package预取、对象存储、多源下载和带宽调度由后续设计处理。
