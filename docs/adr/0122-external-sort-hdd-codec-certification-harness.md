# ADR-0122：外排序 HDD Codec 认证工具与裁决边界

- 状态：Implemented；physical-HDD/Engine certification pending
- 日期：2026-09-13
- 关联：ADR-0031、0048、0117、0120、0121

## 问题

block-framed external sort 已在生产迁移路径支持 Raw、Adaptive LZ4 fast 与 Zstandard level 1，
但组件正确性、logical-I/O 减少和虚拟持久盘 smoke 不能回答真实 HDD 上 wall、CPU、设备传输、
queue/service、cache 与前台干扰的净收益。通用测试若默认在 `tempfile` 或 `/tmp` 建目录，会把
tmpfs/page-cache 速度误写成 HDD 结论；只读取 `ROTA=1` 也会把 Virtual Disk 当作物理盘。

本 ADR 先冻结可重复的 codec 组件 A/B 工具。它用于筛除明显不合格候选并生成原始证据，不替代
完整 Engine migration、cold-cache、混合前台、长稳和双原生发布门禁。

## 决策

### 显式介质与报告输入

基准是默认 ignored 的 production-profile integration test，只在同时提供下列新路径时执行：

- `COGNIVIUM_EXTERNAL_SORT_BENCH_ROOT`：scratch 根，必须已存在、可规范化且不位于
  `/tmp`、`/dev/shm`、tmpfs 或 ramfs；
- `COGNIVIUM_EXTERNAL_SORT_BENCH_REPORT`：同类持久文件系统上的不存在 JSON；以
  create-new 打开并在结束时 `sync_all`；
- 可选 `COGNIVIUM_EXTERNAL_SORT_BLOCK_DEVICES`：逗号分隔的 Linux leaf block 名称；逐 arm
  读取 `/sys/class/block/<name>/stat`，保存 checked delta，不用进程计数冒充设备计数；
- 可选 records、payload、run-memory 和 block 大小只允许在冻结范围内，全部写入报告。

报告必须保存提交、架构、编译器、kernel、CPU、mount、完整 `lsblk`、cache 状态、宿主是否独占、
每次 arm 顺序及所有原始样本。任何缺失硬件计数写为 unavailable，不能替换为零。

### 工作负载与配对

固定覆盖 `repeated`、`correlated`、`high_entropy` 与 `knowledge_like` 四类等长 value。key 使用
固定 big-endian ordinal 并以逆序输入，确保真正执行 spill/merge；source shape 精确计算，
默认参数强制 multi-run/multi-pass。每类执行 Raw、Adaptive LZ4、Adaptive Zstandard 三臂，
至少 30 组，按 pair ordinal 轮换首臂以抵消时间漂移。

每个计时窗口包含 sorter/capability 创建、全部 push、spill/merge、完整重开验证、最终顺序消费、
workspace 回收和 durability sync；不包含参数解析、workload 计划、报告写入及 arm 间正确性比较。
每次重新生成确定性输入，避免用常驻全量 `Vec<SortRecord>` 隐藏进程内存。输出以 record count、
严格递增 key 和 BLAKE3 digest 对拍；main/session budget、workspace、governor in-flight 必须归零。

### 分层计量

每个 arm 同时保存：

1. monotonic wall 与 Linux current-thread schedstat execution/run-delay；
2. `/proc/self/io` read/write syscall 和 storage bytes checked delta；
3. production external-sort logical I/O、run 生命周期、actual scratch peak、codec/probe/CRC 收据；
4. production governor maintenance data/metadata、wait/service 和失败计数 delta；
5. 显式 leaf block devices 的 sectors/read-write I/O/io-ms/weighted-io-ms delta。

logical bytes、process storage bytes、block sectors 是不同层，报告和裁决不得互相替代。读取
`/proc`/`/sys` 的观测开销位于计时窗口外。

### 认证模式

普通运行只生成 `persistent-regression` 报告。设置
`COGNIVIUM_EXTERNAL_SORT_CERTIFY_PHYSICAL_HDD=1` 时还必须满足：

- 明确 leaf devices；工具从 scratch root 的 mount `MAJ:MIN` 递归解析 sysfs `slaves`，声明集合
  必须与解析出的叶节点完全相同；所有叶节点 `rotational=1`，且 model 不含
  virtual/QEMU/loop/ram 标记；
- `COGNIVIUM_EXTERNAL_SORT_HOST_EXCLUSIVE=1`；
- `COGNIVIUM_EXTERNAL_SORT_CACHE_PROTOCOL` 明确本轮是 warm 或由外部 runner 执行的 cold 协议；
- external-sort 及其 common/page-codec/resource-governor/testkit 依赖路径没有 tracked 或 untracked
  修改；报告同时保存相关路径的 `git status --short`，普通 regression 可带脏状态但不能认证；
- 每个 workload/arm 至少 30 样本，设备 stat 在每个 arm 前后均可读且 checked；
- 指定 `COGNIVIUM_EXTERNAL_SORT_CERTIFICATION_CANDIDATE=lz4_fast|zstd_level1`，只对该候选裁决，
  不因另一候选失败阻止报告形成。

即使组件门禁通过，报告也只能标记 `component_candidate_passed`。只有同提交完整 Engine 在 cold/
warm、超缓存、query+ingest+compaction/backup 干扰、队列深度 1/2/4、恢复 RTO、RSS/cgroup peak、
30 对与原生 x86-64/ARM64 全部通过，才可写 `production_hdd_certified`。

## 组件裁决

- 所有 workload 的输出 digest/count 必须三臂逐样本一致；任何错误、计数溢出或资源残留失败；
- `repeated` 与 `knowledge_like` 的候选 logical scratch write bytes 必须相对 Raw 至少降低 15%；
- 指定物理 HDD 认证时，上述两类 leaf-device written sectors 合计也必须至少降低 10%；
- `high_entropy` 的 paired wall 95% 区间上界不得回归超过 5%，logical write 不得增加；
- 任一 workload 的 candidate wall P95 不得回归超过 10%；
- codec/CRC/run/sync 守恒沿用 ADR-0120/0121，不能为通过性能门槛关闭完整重开或耐久屏障。

阈值失败的结果仍写入新报告并标记 rejected，便于审计；不得删除坏样本、只保留最好运行或放宽
阈值后覆盖旧报告。

## 不采用

- 不自动 drop 全局 page cache，也不要求基准进程获得 root；cold 协议由独占 runner 编排并记录；
- 不从 model/`ROTA` 单字段推断物理 HDD；
- 不在默认 CI 执行 30 对介质测试，也不把 ignored 计为通过；
- 不用 `/tmp`、单样本、warm-cache 零 physical bytes 或 codec microbenchmark 决定默认策略；
- 不为基准改变生产完整性、sync、内存/capacity 或 governor 路径。

## 当前验证边界

production-profile 工具、证据缺失使用 `null`、mount→sysfs leaf 拓扑绑定、相关实现 clean-tree
门禁及非 ignored parser/workload 合同测试已完成。干净提交上的 `${PERSISTENT_DIR}` 持久 ext4 smoke
完成四分布 × 三臂 × 30 样本，Raw/LZ4/Zstandard 输出完全一致；压缩分布 logical scratch write
下降 78.43%～95.30%，高熵输入保持 0% 增量。介质是 warm-cache Virtual Disk，未声明 block
devices，故报告只标记 persistent regression；物理 HDD、完整 Engine、超缓存/混合负载和原生
x86-64/ARM64 认证仍开放。原始证据与裁决见
[外排序 HDD Codec 验证记录](../EXTERNAL_SORT_HDD_CODEC_VERIFICATION.md)。

ADR-0127 已将本工具的 mount/partition/slave/leaf、设备属性、block stat checked delta 与通用物理
HDD 拒绝条件迁入 `cognivium-testkit::benchmark::block_device`；外排序仍保留自己的 workload、
clean-tree、候选和收益阈值。实现 `9219beb` 的四分布×三 codec×30-arm 小型持久 smoke 保持输出、
完整性、资源归零与清理语义，重构未改变原报告 schema 或生产排序路径。
