# ADR 0046：共享 memtable 快照与保留内存硬限额

- 状态：Partially implemented；共享路径与预算已实现，生产 admission/性能认证仍待完成
- 日期：2026-09-09
- 关联：ADR-0044/0045；HDD 低内存、活跃写入查询、模块化与双架构硬门禁

## 证据与最终目标

`DeltaMemTable::snapshot()` 当前深拷贝整个 `BTreeMap` 及其 PhysicalRow payload；LocalSnapshot 每次捕获均调用它，历史权威读还可能捕获两次。扫描通过 `all_rows()` 再复制所有 delta 行，freeze/checkpoint 通过 snapshot、rows_through 和 next_delta clone 重复复制。ADR-0045 的性能诊断只测 checkpoint 后空 memtable，不能证明活跃写入的点查成本。

本次目标是固定大小快照捕获、按路径更新、payload 共享、流式 delta cursor，并将所有快照持有的旧 delta 节点/行纳入同一个数据库级保留预算。它不替代后续全部 Engine/索引/恢复的统一全进程预算，也不解决尚未接入文件权威的查询入口。

## 计划与模块边界

1. `common/memory.rs` 提供可复用线程安全共享预算和 RAII reservation，checked 原子预留、释放、peak/used 指标；失败不消耗预算。计量口径是明确的 estimated retained allocation，不冒充 RSS 或 allocator 实测。
2. 独立 `persistent-map` 基础 crate 提供有序持久 AVL map：共享不可变节点与 entry、O(1) root clone、O(log N) floor/get、稳定有序 owned cursor、按路径插入/删除和旧 root 隔离。泛型层不依赖 storage、Engine 或 I/O。
3. `storage-delta` 用该 map 保存 MVCC 键和共享行。现有 logical row/byte admission 保留；新增 retained hard limit，统计所有 root/cursor/行句柄持有的节点和 payload。批次先完成语义和逻辑预算检查，再构造候选 root；任一分配预算失败都不安装候选 root。
4. delta scan、physical/lazy merge、freeze、checkpoint 和历史增补接收共享 owned cursor；不能再通过全量 payload Vec 建立输入。显式返回 Vec 的兼容 helper 保留，但生产流水线不依赖它们。
5. LocalStorage 仅创建一个 delta retained pool，freeze/checkpoint/迁移前后以及旧 snapshot 都共享；释放写入器不影响已捕获 reader。CLI 暴露此硬限额及指标，和 row-group cache 分开记账。
6. correctness/错误与并发测试 → 活跃 memtable 精细 A/B → 文件/服务集成与 E2E → x86-64/原生 ARM64 和双向备份门禁。

## 持久有序容器

节点只保存共享 entry、左右链接、height/count；entry 保存 key/value，其物理内存 reservation 随最后一个引用释放。采用确定性 AVL 平衡，不依赖随机优先级和地址顺序。更新构造不可变新路径，未触及子树共享；旋转同样构造新节点。新 root 在整次操作成功后安装，预算失败留下原 root。节点与 entry 的固定结构、Arc control block 以及调用方声明的 key/value heap bytes 均计入 retained estimate，并预留保守 allocator 开销；共享引用本身不重复计费。

owned cursor 持有 O(log N) 的共享节点栈，逐次返回共享 entry，不要求借用可变 writer，也不预先收集全部行。floor 使用 MVCC 上界 `(id, snapshot)`，随后复核 ID 相等；前一个不同 ID 不能作为缺失对象的结果。Put/Delete/type-change 的选择顺序不变，重复 MVCC key 仍失败。

初版不可变路径构建可能增加纯写入的节点分配成本，必须与原 BTree 实测对比并单列。不得以 `Arc<BTreeMap>` 首次写入的全表 copy-on-write 代替路径更新；也不得只把 payload 改成 Arc 而继续逐请求复制全部 map entry。

## 预算、发布和生命周期

新增 delta retained budget 包含 live writer、旧 snapshot、维护捕获和 deferred row 句柄共同持有的所有 delta 节点/entry。allocation reservation 在分配归属建立前取得，失败返回可重试 backpressure。批次失败释放已构造的临时路径，不改变 active root、logical bytes 或可见行。删除/清空通过候选 root 原子安装；旧 root 仍持有旧行直到最后一个 reader 释放。

同一数据库的 pool 不得因 freeze、历史迁移、新 memtable 或 reader 创建而重置额度。系统遇到长期 reader pin 造成的空间不足必须反压，不能无限扩大预算或静默使旧 reader 读到新状态。公开指标至少包括 used/peak/limit；它们不包含 WAL prepared batch、Engine State、索引、文件目录、输出响应、OS page cache 和 allocator 额外保留，这些仍由完整目标后续的全进程 governor 覆盖。

lazy delta cursor 返回共享行 locator，仅在 winner 被物化时复制 payload；被未来版本/其他类型/删除覆盖的 payload 不复制。physical 维护 cursor 按一行推进，把必要物化限制在 encoder 的已有 row-group/batch buffer 中。文件布局、CRC、压缩、Manifest 与 WAL 格式不变。

## 验收硬门禁

- 持久 map 与独立 BTreeMap 随机操作 oracle 对拍：空树、排序、floor 边界、四类旋转、删除、替换、多个旧 root、线程间 cursor、非 Clone value；结构 height/count/order 自检；预留失败/溢出与 Drop 释放。
- delta：逐 ID/每 snapshot 与历史 oracle 对拍；冻结/删除后旧 snapshot 不变；快照和单点选择不 clone 全表或全部 payload；保留预算耗尽拒绝批次且 head/可见性不变，释放旧 reader 后恢复。
- scan/maintenance：early stop、同 ID 跨 source 的覆盖/type-change/tombstone、重复 key fail-closed，验证 shared handle 生命周期；freeze/checkpoint/迁移仍受同一个 pool 管理，并通过文件 reopen/backup/lease 测试。
- 性能：1k/10k（可扩展 100k）× 128 B/4 KiB，非空 memtable；快照、snapshot+point、持有 reader 时的写入、顺序 cursor/early stop、freeze/checkpoint 分项。与真实旧 BTree 深 clone 对照，至少 30 批次、完整结果 oracle、分位数/样本分布、retained bytes/peak、写入回归和快照随规模增长趋势。
- 文件与 Engine 集成在 `/dev-data`；CPU/memory-only 对照明确不称 HDD I/O。补充 checkpoint 后再写入的 HTTP 当前/历史 GET，不能只在空 memtable 断言性能。
- fmt/clippy/full tests、3000 行/依赖方向/正式文档门禁、Raw/压缩 E2E、原生 x86-64/ARM64、双向备份互操作全部阻断。结果与未完成范围写入 PERFORMANCE 和需求矩阵。

## 实现边界与后续必做项

共享有序树、流式 delta 输入、数据库唯一 retained pool 和 CLI/指标已接入；持久格式与 CRC/压缩契约不变。`Retained<PhysicalRow>` 直接拥有 reservation，防止 map entry 先释放而 deferred locator 仍持有 payload 时漏计。显式 Vec helper 仅供兼容/测试，生产 merge/维护不依赖它们。

现有 StorageEngine 的 prepare/publish 边界尚未把 retained 预留带到 WAL 前；长 reader 使 publish admission 失败时，Engine 的已提交 WAL 必须重放、readiness 失败且后续提交/权威读取拒绝。下一步必须设计可消费的 prepared reservation 与维护/并发发布协调，不能用 prepare 时的瞬时 used 检查代替真正预留。其他 pending：顺序全 scan、freeze/checkpoint 的 30 样本回归与并发干扰、100k/超内存、原生 ARM64 性能、独占真实 HDD/NVMe/cold cache 与全进程 governor。共享 AVL 的纯写入成本须继续量化，不能仅凭 snapshot 加速宣布存储性能全部达标。
