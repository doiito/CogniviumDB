# ADR-0214：版本化复制页codec与HDD自适应压缩

状态：Accepted；内建三codec功能链已实现，物理HDD与双原生认证仍开放

## 背景

复制协议v1已经在每个page descriptor中保存codec、encoded/decoded长度和decoded CRC，并把descriptor及实际encoded payload摘要纳入
package identity；共通页codec组件也已经提供版本化registry、Raw/LZ4 fast/Zstandard level 1、可扩展压缩探针、session内存上界和父预算。
但本地package sink、完整校验、visitor和导出器仍只接受Raw，因而协议声明与可执行能力不一致，也无法通过减少顺序传输字节评估机械盘收益。

不能把“压缩后文件更小”直接等同于HDD更快：压缩会增加CPU、session与双缓冲峰值，低熵与高熵页的收益不同，warm cache还会掩盖介质成本。
同样不能为复制单独复制一套压缩、CRC或SIMD实现，否则跨架构格式和损坏语义会漂移。

## 决策

### 1. wire identity与可扩展runtime

协议v1保留现有三种稳定codec identity：Raw、adaptive LZ4 fast和adaptive Zstandard level 1。它们映射到共通`PageCodecKey`的固定
ID/version；package canonical digest的既有单字节编码不变，因此已发布Raw fixture逐字节兼容。未知codec或未注册版本必须在创建staging、
读取payload或修改私有WAL前失败，不能静默按Raw解释。

本地复制层只依赖注入的`PageCodecRuntime`，不直接依赖具体压缩实现。默认composition使用内建registry；高级composition可在runtime尚未共享前
注册扩展实现。协议增加新wire identity时必须先分配稳定ID/version、冻结canonical digest编码并提供旧reader明确拒绝行为，不能复用已有identity
改变算法。

### 2. 完整性顺序

每个page按以下顺序处理：

1. 先验证descriptor边界、offset、encoded/decoded长度及配置的expansion ratio；
2. 对Raw要求encoded与decoded长度相等并直接借用输入；压缩页通过registry选择decoder并产生精确decoded长度；
3. 对decoded规范record流计算共通CRC32 runtime并与descriptor核对；
4. 解析record magic、长度和连续commit coverage，再向上层visitor交付borrowed canonical payload；
5. package payload BLAKE3始终覆盖磁盘上的encoded字节，最终同时核对encoded字节总数、record count和payload digest。

CRC硬件派发继续由共通runtime负责；x86-64、ARM64和portable kernel必须对同一decoded字节产生完全相同结果。codec错误、长度欺骗、CRC错误、
record错误和整包摘要错误均失败关闭，不能把某一层的成功替代下一层验证。

### 3. 导出策略

导出计划新增显式策略：Raw、adaptive LZ4 fast或adaptive Zstandard level 1。adaptive策略先运行版本化、可替换的压缩探针，仅在探针允许时
调用encoder；压缩结果还必须满足最小节省比例并严格小于Raw，才把该页标记为对应codec，否则逐页回退Raw。策略不改变decoded page边界、
record coverage或CRC，因此不同实现只能影响物理page选择，不能影响逻辑WAL历史。

Raw保持生产默认，避免在没有目标介质证据时改变CPU、RPO带宽或恢复时延。配置与receipt必须报告尝试、接受、回退、decoded/encoded字节，
使A/B能区分probe、codec、I/O与fsync成本。

### 4. 资源与失败原子性

所有资源在私有namespace创建或首个source page读取前按checked arithmetic冻结：最大encoded buffer、最大decoded buffer、encoder/decoder session
上界、page directory、Manifest和codec输出最坏上界。codec runtime必须与调用方父内存账户相同，或者由调用方持有覆盖整个局部runtime的单次
父reservation；禁止独立隐形预算。

decoder在读取任何page前为本批出现的全部codec执行`prepare`，使未知codec和session内存不足前置失败。单页buffer在整个package内复用；
encoded与decoded不能同时无限增长。少1 B、expansion ratio超限、allocator失败和codec contract超界都不得发布package或推进CURRENT。

本地spool的sink与重开完整校验使用同一解码器和验证函数；receiver installer也复用同一visitor，不实现第二套格式逻辑。package发布仍是
payload sync、Manifest sync、staging directory sync、no-replace rename和packages directory sync，压缩不改变耐久协议。

### 5. HDD与硬件加速门禁

性能矩阵必须在项目持久盘或指定物理HDD执行，不使用`/tmp`、tmpfs或只含warm-cache decode的数字声称HDD收益。相同fixture、page边界、
durability、内存、线程数和queue depth下至少比较Raw/LZ4/Zstandard，分别报告生成、encoded写入、fsync、cold/warm完整读取、decode、CRC、
WAL apply及端到端wall/CPU/字节。

只有物理HDD端到端P95有稳定收益且CPU、内存、前台P99与恢复时间不越门槛时，才能改变默认策略。额外手写SIMD必须保留portable oracle、
runtime capability dispatch、未对齐/tail/损坏差分和双原生fixture互认。`io_uring`、Direct I/O或并发queue depth仍需独立A/B与故障语义，
不随压缩实现自动启用。

## 模块设计

```text
crates/replication-api/
└── lib.rs                         # 稳定wire codec identity与descriptor

crates/replication-local/src/
├── codec.rs                       # wire identity→PageCodecKey、计划与session准备
├── format.rs                      # decoded CRC、record framing与coverage
├── export.rs                      # adaptive逐页选择、统计与Raw兼容入口
├── package_reader.rs              # encoded摘要、解码、流式visitor
├── writer.rs                      # sink逐页强验证
└── store.rs                       # 注入runtime与重开完整校验

src/engine/replication/
├── wal_export.rs                  # 来源配置、父预算与导出receipt
└── install/wal_apply.rs           # 复用通用visitor和解码内存计划
```

各文件继续受3,000行门禁约束；codec映射、CRC、压缩探针、session pool和内存账户是共通能力，不在Engine复制。

## 验收门禁

1. Raw既有golden bytes/package digest不变；三策略跨页、多record及大record往返相等。
2. 高熵页确定性回退Raw；低熵页采用配置codec；混合package可逐页使用不同codec。
3. encoded/decoded长度、codec、CRC、record coverage、payload BLAKE3任一篡改均失败关闭。
4. 未注册codec、session内存少1 B、双buffer少1 B、expansion ratio和codec contract错误在可见性前拒绝，所有额度归零。
5. spool publish/reopen/source visitor、receiver WAL apply和备份恢复消费同一压缩fixture。
6. 默认依赖图不含故障控制器；错误、panic与独立进程退出仍只留下不可见staging或完整package/generation。
7. 原生x86-64与ARM64双向消费Raw/LZ4/Zstandard fixture，portable与硬件CRC结果一致。
8. 持久物理HDD报告满足本节A/B合同后，才允许提交默认策略变更；否则默认保持Raw。

## 未关闭范围

- 网络层内容协商、传输加密和断点分块ledger；
- 非内建wire codec identity的格式版本升级；
- 由物理HDD证据驱动的默认压缩切换；
- `io_uring`、Direct I/O、自定义SIMD和并行copy默认启用。
