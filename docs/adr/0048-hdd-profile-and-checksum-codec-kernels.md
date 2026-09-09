# ADR 0048：HDD 存储规格与可验证校验/压缩内核

- 状态：Partially implemented；CRC 共通内核与页去重校验已实现，HDD 全架构与性能认证未完成
- 日期：2026-09-09
- 关联：ADR-0031、0042～0047；需求矩阵中的存储、跨架构、性能与全局预算要求
- 输入：完整阅读工作区 `CogniviumDB_HDD存储结构评审与最终优化设计.md`，824 行，SHA-256 `b78c9461400bc327ba80b80a476f41ef33cb0dc2dbd91123648bee6f7e324124`。正式规格在本仓库独立描述，不依赖外部项目实现。

## 评审结论与实施顺序

采用统一 WAL/MVCC/Manifest、稳定身份、不可变专用基座与受控局部增量。实体/Claim 不改成全局时空排序；事件保持时间主序，空间索引仅作为可扩展专用 provider。保留完整可见性与增量覆盖证明，不能为了剪枝漏掉更新、删除、类型变化或索引空洞。

优先级为正确性/耐久 → 冷热读取尾延迟 → 维护债务有界下的摄取 → 内存及读写放大。所有参数都是待实测的起点，不能继承没有同条件原始数据的固定 QPS/P99 或写放大承诺。

| 工作项 | 设计约束与模块归属 | 当前边界 |
|---|---|---|
| 提交准入 | Engine → storage prepare → WAL → 发布；真实候选预留 | ADR-0047 已覆盖 delta，WAL 空间/索引/全进程仍待完成 |
| 页与 extent | 独立压缩校验页和连续读取 extent 分离；范围内去重/合并，deadline 与预算约束 | 保留已有 32 KiB 页、1 MiB extent；不把参考的 64 KiB 覆盖实测选择 |
| 路由/增量 | 分级范围目录、按需 filter、每个查询子范围 source 上限与长版本链限额 | 当前全局有序 Base/Run 路由不是完整局部范围目录 |
| 局部 checkpoint | 同代发布范围/列组水位和完整 coverage；全局 WAL 截断不能取局部最大水位 | 需独立 Manifest/coverage ADR、故障与旧快照 oracle 后实施 |
| 专用布局 | 图 CSR/CSC、posting/positions、Evidence 窄读取、packed vector 冷路径 | 不能用现有全量内存索引代替超内存读取验收 |
| 全局预算 | 恢复、目录、压缩 scratch、查询、索引、WAL 与 pin 共用 Governor | retained/cache 两个局部额度不等于进程上限 |
| 按盘调度 | 同一物理设备共享预算；浅队列、前台 deadline、必要维护保底 | positioned I/O 默认；多文件 offset 不能当物理磁头顺序 |
| 算法内核 | 安全共通接口、portable oracle、能力探测、差分与分项基准 | 本次先落地 CRC 内核和 Raw 页去重校验，压缩算法切换另需证据 |

执行顺序：完成已设计的提交准入 → 本 ADR 校验内核/页校验去重 → 校验与压缩分项对照 → 完整 I/O/内存账本 → 范围 source 控制与局部 checkpoint → 专用冷读取与设备调度。每项设计、代码、测试、证据分开记录；不沿用人员或日历阶段作为删减功能的依据。

## CRC 算法与格式契约

既有 WAL/Columnar/Run/Manifest 的 CRC 是 CRC-32/ISO-HDLC（IEEE），反射多项式 `0xedb88320`、初始/最终异或 `0xffffffff`，`123456789 → cbf43926`。它不是 CRC32C；不能因某个 CPU 有 CRC 指令而静默换多项式。BLAKE3 完整文件强摘要继续保留，CRC 不作为恶意篡改的认证码。

锁定的依赖已经为 x86-64 提供 SSE2/SSE4.1/PCLMULQDQ 检测和优化实现，为 little-endian ARM64 提供 CRC capability 检测。沿用其安全公开 API，不调用隐藏的 internal baseline/specialized 函数，不新增产品 unsafe，也不使用全局 target-cpu=native。小块可由依赖内部采用表算法；“选择硬件 backend”不表示每个长度都必经 SIMD。

`common::checksum` 作为无存储/业务依赖的共通窄接口，集中 `hash/Hasher` 和显式 `Crc32Kernel`。提供 `auto`、`portable`、`hardware` 三种策略：auto 沿用已有依赖选择；portable 使用安全 slicing-by-8 IEEE 表算法，供无增强机器、故障诊断和差分；hardware 在能力缺失时失败而非伪装成功。用独立逐 bit oracle 与已存在的固定文件摘要证明等价。运行时只选择实现，不改变任何磁盘标识或字节。

进程默认 kernel 用 OnceLock 固定，首次存储使用前可配置，之后不同配置报错，不能运行中改变。CLI 增加全局 `--crc32-kernel` / `COGNIVIUM_CRC32_KERNEL`；serve 启动报告策略、架构 backend 和 fallback reason。库默认 auto，测试用独立 kernel 对象比较，无需修改进程环境或共享全局测试状态。所有 WAL、Base、Run 和文件校验调用收口到该接口；依赖只由 common 拥有。

## 页校验与压缩细节

Raw 页的 encoded 与 decoded bytes 相同。编码只计算一次 CRC 并写入两个既有字段；解码先验证 encoded CRC，再验证 Raw 尺寸/版本以及两个声明 CRC 相等，不再扫描同一 bytes 第二次。压缩页仍分别校验压缩前后字节；不能用 encoded CRC 代替 decoded CRC。eager 和 lazy 路径使用同一个 checked page decoder，避免其中一个路径漏掉校验。错误数据、错误声明 CRC、尺寸/膨胀比/版本/未知 codec 均保持 fail-closed；文件字节与 golden digest 不变。

当前 raw 默认、adaptive 低等级 Zstandard 可选。保留不可压缩预筛选、最小节省与最大膨胀比；不要默认启用高等级冷压缩。LZ4、更多低等级/字典压缩、SIMD 整数解码作为独立候选，先明确 codec ID/version、字典 identity、workspace 上限及 scalar/跨架构解码兼容，再在相同页和实际读写路径下比较。未验证的 SIMD 或 compression 默认切换不进入本次实现。

## 验证与性能裁决

1. CRC：空串/标准向量/单 bit 翻转、0～至少 32 字节非对齐、7/8/15/16/31/32/63/64/127/128/129 和页/extent 边界、随机数据、任意 chunk 切分/克隆及跨线程；auto/portable/可用 hardware 与独立 bit oracle 相同。
2. 页：Raw/压缩与 eager/lazy 对拍；分别破坏 encoded CRC、decoded CRC、长度/版本/数据；压缩流损坏与超限拒绝。旧 v2/v3、WAL、Run 和 Manifest golden digest 不变。
3. E2E：原生 x64/ARM64 均执行 auto、portable（含 adaptive/低 cache）完整 HTTP/备份/恢复；跨架构且跨 kernel 消费备份，错误 kernel 配置失败。没有硬件 feature 的环境仍可运行 portable，不能用 QEMU 代替原生门禁。
4. 分项：production、至少 30 个交替顺序样本，CRC 比较直接旧依赖/共通 auto/portable；页比较旧重复校验路径/共享 checked decoder，Raw、可压缩和不可压缩页分别记录。保留 P50/P95/P99、配对区间、raw samples、输入 digest、编译器/CPU/架构。CPU 微基准不冒充 I/O 吞吐。
5. I/O 验收：持久目录、真实介质和温度清单；HDD 型号/CMR或SMR/转速/盘数/RAID/文件系统/持久化设置，记录实际块设备读写、source/page/extent、fsync、CPU、RSS/cgroup/file cache。虚拟 ROTA=1 只称持久工作盘，warm/reopen 不能称冷读。不自动清空共享主机 cache。
6. 生产 HDD：0.5/2/10/50 倍总内存数据，1/2/4 GiB 档，读写混合/偏斜/历史/索引/备份干扰，P95/P99 与 Recall 固定；24 小时初验、7 天候选、30 天长稳，维护/source/WAL/索引 lag 无长期增长。环境不足时明确 pending，不捏造 SLO。

默认算法启用继续服从 ADR-0031 的端到端收益 ≥10%、95% 区间不跨零、核心 P95 回退 ≤3%、P99 ≤5% 等门槛，x64/ARM64 分别裁决。本次 auto 仅收口现有硬件实现，不宣称新增 SIMD 加速；Raw CRC 去重必须经过兼容/损坏与性能实证。io_uring/Direct I/O 不因本 ADR 自动启用。

## 本次实施与证据

`common::checksum`、独立 portable 表内核、启动配置/自检、存储调用收口、共通 checked page decoder 已落地；复用 `testkit::benchmark` 保存环境/原始样本/配对区间。自检/损坏/版本/膨胀比、独立进程 auto/portable 生成 Raw/adaptive 文件逐 byte 恒等以及旧文件恢复测试通过。两种原生架构各四组合 HTTP E2E、跨 kernel/跨架构备份和依赖安全扫描继续作为发布门禁。

分项数据及不利结果见 [PERFORMANCE](../PERFORMANCE.md)。Raw 平均相对耗时改善不等于 P95 每项改善；压缩页没有稳定收益证据，CRC 共通入口存在固定开销。默认维持原加速依赖与 Raw 压缩策略。周期251页的预筛选假阴性、受控双架构/真实 HDD、全局预算、范围维护和设备调度仍明确 pending，不以本次完成的 CRC 工作冒充完整 HDD 方案。
