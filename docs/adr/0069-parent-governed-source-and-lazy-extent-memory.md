# ADR 0069：父预算治理的源读取缓冲与延迟 extent

- 状态：Implemented；本机 x86-64 门禁通过，原生 ARM64 与目标物理 HDD 认证待 CI/专用环境
- 日期：2026-09-11
- 关联：ADR-0042、0044、0059、0067、0068；持久文件读取、延迟物化与全进程内存硬边界

## 问题与所有权审计

ADR-0068 已在 row-group cache miss 前预留 decoded row owner，但该 reservation 只覆盖最终 `PhysicalRow` 容器和其字符串/payload。文件型 `ByteSource` 随后仍会为完整 block、目录或 metadata extent 分配一个独立 `Vec<u8>`；解码期间 source buffer 与 decoded rows 同时存活。内存源返回借用 slice，不产生这份复制。若把两者都按 row estimate 计费，会漏算文件读取峰值；若无条件按读取长度计费，又会重复计算内存后端已有的 resident bytes。

v3 延迟 payload reader 还在每个活跃 group 上保留一个 `CachedExtent { bytes: Vec<u8> }`。该 extent 可被返回的 lazy row 长期 pin，并在换页时与 source buffer、单页 decoder 输出和新 decoded extent 短暂重叠。`max_read_extent_bytes` 只限制单个 reader，不限制多个 Base/Run、旧 snapshot 和并发请求的合计；因此它不是进程内存承诺。

lazy metadata 读取把一个文件 extent 复制为八个列 buffer，再解码 header/range。已有字节上限能阻止地址空间溢出，但没有在读取和列复制前与进程父池竞争。父池不足时继续读盘只会增加 HDD 队列并在更晚阶段失败。

本 ADR 只治理非 resident source allocation、lazy metadata 临时列、lazy decoded extent 与页 decoder 输出 scratch。返回给调用方的 `PhysicalRow`/payload、eager parse 的完整中间列和 writer 编码工作区具有不同的所有权转移规则，必须由后续 ADR 使用可携带 reservation 的结果/编码 owner 接入；不得把本 ADR 描述成所有 Columnar heap 已治理。

## 决策

### 独立读内存模块

新增 `storage-columnar::read_memory`，只负责内存域、准入、错误映射和 usage，不解析格式、不持有 cache 锁。一个数据库级 `ReadMemoryPool` 从 ADR-0068 已注入的 Columnar 父池派生三个可借用子域：

1. `source`：文件型 header/directory/block/metadata/payload extent 的 owned source buffer；
2. `lazy_extent`：`PayloadPageReader` 当前保留的 decoded extent；
3. `lazy_decode`：metadata 列复制和单页 decoder 返回值等短期工作区。

三个子域的局部上限均不放大进程根；它们可以借用父池剩余额度，但任意时刻 cache、filter、decoded rows、codec session 和这些读 buffer 的合计仍由同一进程父池截断。每个子域公开 `used/peak/limit/rejections`。计量是 allocation ownership estimate，不冒充 RSS。

### 非 resident source 的先准入后读取

`read_source_bytes_governed` 固定执行：

1. checked 验证 offset、length 和 source 边界；
2. 若 backend 提供长度完全匹配的 resident slice，直接返回借用 owner，不新增 allocation 或 reservation；
3. 否则在 `source` 子域预留完整 length；失败返回 retryable `COLUMNAR_READ_MEMORY`，不得调用 `read_exact_at`；
4. reservation 成功后才 `try_reserve_exact`、初始化 buffer 并读取；
5. owned bytes 与不可 clone 的 reservation 置于同一 `GovernedSourceBytes`，直到校验/解码结束共同释放；错误与 unwind 依赖 RAII 归还。

v2/v3 open、verify、runtime full-group decode、lazy metadata 和 lazy payload extent 都必须走这一入口。point-filter loader 已由 `BoundedCache` 在读前为其最终 resident bytes 取得 reservation，不再叠加 source token。

### Lazy metadata 与 decoded extent

调用 lazy metadata 读取前，根据已验证列目录的连续 extent 长度在 `lazy_decode` 子域取得同量 allowance；文件后端读取时 `source` 子域同时覆盖原始 extent，八个返回列的总长度由 `lazy_decode` 覆盖。header/range 解码完成且列 buffer 释放后 token 立即归还。父额度拒绝必须发生在 metadata source read 前。

`PayloadPageReader::load_extent` 在锁内先计算物理长度、decoded capacity 和最大单页 decoded 长度，然后释放不覆盖请求的旧 extent owner。它按固定顺序取得：

1. `lazy_extent` 的 decoded capacity reservation；
2. `lazy_decode` 的最大单页 decoded output reservation；
3. `source` 的物理 extent reservation（仅文件后端需要）。

三项全部成功后才允许 payload source read。成功时只有 decoded bytes 与 `lazy_extent` token 一起安装到 cache；source 和 page scratch 在调用返回前释放。失败或 unwind 不安装半个 extent，也不泄漏 token。替换旧 extent 时先释放旧 owner，避免为了同一单槽 cache 强制要求双份 resident 容量；失败后允许同一请求在额度恢复时重试。

单次 materialization 返回的 payload `Vec` 仍由调用方拥有，不在 extent token 中。extent token 不能在返回 payload 后继续替它计费，也不能提前释放后声称输出受控；该边界在 metrics 和需求追踪中必须保持显式。

### 配置与启动门禁

生产 Engine 在创建数据库目录前验证 Columnar 父池至少能容纳单个 `max_row_group_bytes` source buffer；`max_read_extent_bytes` 已不大于该上限，但仍在 `ColumnarLimits` 中独立校验。该检查只证明单请求可执行，不保证并发请求全部立即成功；父池竞争失败使用可重试背压。

embedded 隔离构造器建立 checked 本地根，至少覆盖 memtable、resident row/filter cache、一个 decoded group、一个最大 group source buffer、一个 lazy decoded extent 和一个页 decode scratch。该根只治理单实例，不能冒充进程级共享。

## 模块与接口拆分

- `storage-columnar::read_memory`：三个子域、usage、拒绝计数和稳定错误；
- `storage-columnar::source`：borrowed/owned 读取路径与 token-coupled `GovernedSourceBytes`；
- `storage-columnar::codec` / `format_v3`：显式接收 read-memory context，不自行创建隐式全局；
- `storage-columnar::reader`：把数据库级 context 传给 open/verify/block/lazy metadata；
- `storage-columnar::lazy`：extent replacement、page scratch 与最后 owner 释放；
- `storage-local::resources` 与 Engine：只负责父池组合、启动预检和 metrics 映射。

不得把内存治理、I/O governor 或格式逻辑堆回 `engine.rs`。每个源文件保持 3,000 行以内；新增独立模块而不是继续扩大 `cache.rs` 或 `lazy.rs` 的职责。

## 实现顺序

1. 实现可 clone 的 `ReadMemoryPool` 和只读 usage；用并发测试证明三个子域竞争同一父池。
2. 实现 governed source owner，接入 v2/v3 open、verify、full-group、metadata 与 payload extent；保留原 public 非治理 helper 的兼容语义。
3. 接入 lazy metadata、decoded extent 和 page output scratch，补齐替换、错误、panic、pin/drop 与额度恢复测试。
4. 将 usage 映射到 LocalStorage、Engine 和 `/metrics`，增加创建目录前配置负路径。
5. 运行格式、架构、全特性 clippy、全量/故障/进程/E2E 门禁；在 `${PERSISTENT_DIR}` production profile 复测选择性 point/lazy 读取，报告父子 peak 与 source calls/bytes。无法控制物理冷读时必须明确标为持久工作盘热缓存未知。

## 验收门禁

- 非 resident source 额度不足时 `read_exact_at` 调用数和字节数保持不变；释放竞争 token 后原请求成功；
- resident memory source 不产生 source-buffer reservation，持久字节和跨架构摘要不变；
- lazy metadata、extent 或 page scratch 任一拒绝都在 payload source read 前发生，错误 retryable 且不标记损坏；
- extent cache 命中不重新读取或重复 reserve；替换、reader/lazy row drop 后 used 精确归零；
- source error、decoder error、lock error 和 panic/unwind 不泄漏，所有 usage 永不超过各自 limit 或进程父 limit；
- v2/v3、Raw/adaptive、point/full scan/lazy batch、checkpoint/reopen 与备份语义不变；
- x86-64 与 ARM64 执行相同 correctness/错误门禁；只有两套原生结果都通过才能关闭跨架构项；
- 性能报告必须使用 production profile 和持久路径，至少 30 个交替样本，记录 P50/P95/P99、物理/逻辑读取、cache hit、父子 peak 和正确性摘要；虚拟盘或物理读取为零时不得称为 HDD 冷读认证。

本 ADR 不改变文件格式、CRC 多项式、压缩算法、默认 Raw 策略或 I/O backend。CRC/codec 的 SIMD 仍由 portable oracle 后的运行时能力选择；io_uring 与 Direct I/O 继续要求目标介质上独立证明收益、取消/短读/同步语义和跨架构退化路径后才能启用。
