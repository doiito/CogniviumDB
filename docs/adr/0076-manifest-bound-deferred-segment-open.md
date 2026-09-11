# ADR 0076：Manifest 绑定的延迟段打开与按页完整性验证

- 状态：Implemented；本机功能/质量及持久 ext4 warm A/B 通过，物理 HDD 与原生 ARM64 性能认证待外部环境
- 日期：2026-09-11
- 关联：ADR-0042、0043、0045、0048、0052、0056、0060～0062、0068～0069、0075；HDD 启动读放大、不可变文件、校验边界

## 背景与问题

当前 v3 Base/Run 打开会读取每个 row group 的完整 block、解码全部 payload page、重算整段 BLAKE3/CRC，再构造只在查询时才需要的 lazy layout。该路径正确但把“服务重启固定可信 generation”和“离线完整校验”绑定为同一个成本：数据远大于内存时，启动 I/O 与解压 CPU 随所有活动 payload 线性增长，即使启动后只访问很少的 ID。

v3 已具备可分层验证的基础：文件头、group header/footer、column descriptor、authority column、payload page directory、每个 encoded/decoded payload page 与可选 membership partition 都有独立校验；storage Manifest 又持久记录不可变文件的长度、完整文件 BLAKE3、CRC、行数和 generation。发布路径在 Manifest 切换前已经对刚写文件完成重开校验，reader lease 防止活动文件被替换或回收。

因此可以把生产重开拆成“持久证明约束下的 metadata open”和“显式 full verification”，但不能把未验证路径开放给任意字节源，也不能在 payload 被实际读取时跳过页校验。

## 决策

### 两种明确的打开模式

`SegmentReader` 保留现有完整打开：不信任调用方元数据，读取并验证整个 segment，返回 `FullyVerified` reader。新增带 `ExpectedSegmentIntegrity` 的 manifest-bound 打开，只接受：

- `blake3` 完整文件 digest、文件 CRC、预期 row count 和不可变 region 长度；
- v3 文件；v2 缺少独立 payload page 校验，仍强制完整打开；
- storage-local 从当前已校验 Manifest 构造的 Base/Run binding。通用内存/custom source、临时 staging 和无 Manifest 文件不得默认使用。

manifest-bound 打开返回 `DeferredPayload` reader。它报告 Manifest 中的完整文件 identity，而不是声称本次打开已经重算该 identity。API 暴露 `integrity_state()`，调用方与指标必须能区分两种状态。

### metadata open 的验证集合

对 v3 段，延迟打开仍必须读取并 fail closed 验证：

1. 文件 header/footer、版本/features、长度、header/footer CRC、group/row/commit 声明和 flat directory 的 canonical coverage；
2. 每个 group header、descriptor 与 footer；header/footer CRC、descriptor BLAKE3、目录中的 block CRC 声明、offset/length/row/commit 连续性必须一致；
3. 八个 authority metadata columns 的 CRC 与规范解码，得到完整 `(ResourceId, commit)` 顺序、type/schema/operation、payload logical range、min/max、唯一性、同质 Put 类型和保守 decoded bytes；
4. payload page directory 的 CRC、页数、codec capability、逻辑/物理连续覆盖、膨胀边界和每页 encoded/decoded CRC 声明，但不读取或解压 page body；
5. 已存在的 membership partition 必须读取、验证 column CRC/算法 envelope，并逐 authority key 检查无 false negative；未知 optional column 的内容留到完整验证，required/flags/codec 契约仍在 descriptor 阶段拒绝。

该模式仍为 `O(row groups)` metadata open，不是分级目录。它消除 payload body 读取/解压，不隐藏 group directory 与 authority metadata 的成本。分级根→叶目录需要新格式与独立 ADR。

### 查询期与完整校验

- v3 lazy point/batch/cursor 读取 payload 时继续通过现有共享 page reader 验证 encoded CRC、codec/version、decoded size/expansion 与 decoded CRC；任何错误只使整个调用失败，不返回部分 row。
- full-row cache miss、`all_rows` 与 eager scan 读取完整 group，并验证 block CRC、所有 column CRC、payload page 和行级权威约束。
- `verify()` 始终执行全段读取，重算完整文件 BLAKE3/CRC，并与 Manifest identity 比较；成功后不原地升级共享 reader 状态，避免并发调用把一次瞬时检查误作永久介质证明。
- `LocalStorage::verify_active_files()` 在 maintenance mutex 与 maintenance I/O context 下固定当前不可变 FileReadView，逐一执行 Base `SegmentReader::verify()` 和 Run 外层+inner full verification；只读返回，不发布、不修复、不回收。`Database::verify()` 在 WAL sync 后先调用该物理校验，再验证 recovery pack/WAL 语义流，因此管理 CLI 的成功结果覆盖当前活动存储文件，而不是只覆盖日志。
- 新 Base/Run 在 Manifest 发布前必须使用完整打开或显式 `verify()`；backup readback、`verify-backup`、迁移输入和 scrub 不得用延迟打开替代完整校验。
- 普通启动只对活动、Manifest 绑定的 v3 Base/Run 使用延迟打开。Manifest 解析、长度/行数或 digest 算法/编码不合法时拒绝；digest/CRC 值是既有发布证明，普通启动不把未重算的相等关系表述为当前介质校验结果。

### 信任、故障与生命周期

延迟打开依赖的是“先前完整校验的不可变 artifact + durable Manifest identity + generation/lease”，不是对当前介质所有字节的即时证明。静默介质损坏可能在命中页、完整 verify 或 scrub 时才暴露；运维状态必须如实标为 deferred。若部署要求启动前发现任意冷页 bit rot，应配置/执行 full verify 并承担顺序读成本。

文件发布后不得原地修改；测试用 mutable source 只用于证明命中页和 full verify 能检测变化。reclaim 仍在所有 reader/backup/index lease 释放后发生。metadata open 的临时 source、authority decode 与 page-directory buffer继续使用共享 Columnar 父级内存池，拒绝和 unwind 后 used 必须归零。

### 可观测性

Columnar reader 增加：

- `segment_full_opens`、`segment_deferred_opens`、`segment_full_verifications`、`segment_full_verification_failures`；
- `deferred_open_payload_bytes`：按页目录声明、本次未读取的 encoded payload body 字节；
- `deferred_open_payload_pages`：本次仅验证 descriptor、未读取 body 的页数。

既有 source calls/bytes/errors、metadata、payload page/extent、codec/CRC 和父内存指标继续作为证据。计数是进程内饱和统计，不参与正确性；software bytes 与 process physical bytes 仍分开报告。

## 正确性与兼容性

- v2/v3 字节格式、canonical digest 和跨架构结果不变；新 writer 仍输出 v3。
- 没有 `ExpectedSegmentIntegrity` 的 API 行为不变，仍在返回 reader 前完成强校验。
- expected length/rows 与当前 metadata 声明不一致时拒绝；digest 必须是规范 64 位小写十六进制 BLAKE3，不接受未知算法。deferred 模式保留 Manifest digest/CRC identity，但只有 `verify()`、backup copy/readback 或 scrub 的全量重算能够判断当前所有字节是否仍与该 identity 一致。
- metadata open 生成的 group 路由、可见行、filter 结果与 full open 必须逐字节一致；删除、类型变更、跨 group 版本链和旧 snapshot 不得因延迟 payload 复活旧值。
- 延迟打开不降低 page codec 注册表、CRC kernel 或压缩算法的兼容门禁；x86-64/ARM64 对相同文件必须得到相同路由和错误。

## 验证门禁

- 正确性：空/单/多 group、Raw/adaptive、filter off/on、cache/no-cache、point/batch/lazy/eager/all_rows 与 full-open oracle 对拍。
- corruption：header/footer/directory、group header/descriptor/footer、authority、payload page directory 和 filter 在 open 阶段拒绝；未命中 payload body 损坏可延迟打开，但命中读取及 `verify()` 必须拒绝；不得返回部分 batch。
- 信任：错误 expected length/rows、非规范/非 BLAKE3 digest、v2 请求延迟时均 fail closed 或明确走完整模式；篡改 Manifest digest/CRC 值不冒充“已重算”，并由显式 full verify/backup/scrub 检出；staging/publication/backup 不得误用 deferred。
- 资源：最小父预算 exact boundary、`-1` 拒绝、I/O error、deadline/cancel（查询期）和 panic 后 reservation 归零；打开不保留 authority/payload-directory 大缓冲。
- 集成：新发布仍执行完整校验；重启从 Manifest 使用 deferred；checkpoint/flush/reopen、backup/verify、旧 writer fixture、Error/unwind/独立进程退出和六轮 HTTP E2E 不减少。
- 结构：单文件 3,000 行、safe-core、正式文档、locked production build，以及原生 Linux x86-64/ARM64 和双向 artifact 门禁。

## 性能裁决

在非 tmpfs 持久文件系统，以相同 v3 文件交替执行 full open 与 manifest-bound deferred open。至少包含 Raw/adaptive、1/16/128 groups 和 payload-heavy case，每项 30 对样本；每轮核对 row/range/point/batch oracle，并记录 P50/P95/P99、paired mean 95% 区间、source calls/bytes、payload pages/bytes avoided、codec/CRC、进程 I/O、物理 I/O和峰值内存。

首批采用门槛：payload-heavy 16/128-group 的 deferred source bytes 必须低于 full 的 25%，不读取任何 payload body；paired mean 95% 区间上界小于 0；metadata-heavy 或单 group 回归必须完整记录。物理读取为零或环境是虚拟盘时，只能声明用户态读取/解码放大下降，不能声明 HDD cold-start/RTO 改善。

只有独占目标 HDD 的 cold/warm 启动、并发读取、checkpoint/backup 干扰、cgroup/OS cache、原生 x86-64/ARM64 和故障注入达标后，才能把具体 RTO/P99 写入部署规格。该 ADR 不启用 Direct I/O、`io_uring`、新压缩算法或自有 SIMD。

## 不采用的方案

- 不在所有 `SegmentReader::open` 上默认跳过全文件校验；未绑定 Manifest 的任意 source 没有持久证明。
- 不只读 footer 后立即服务；路由所依赖的 group/authority metadata 必须在当前打开中逐项校验。
- 不把 Manifest digest 当作本次已重算 digest；状态和指标明确标记 deferred。
- 不为了启动更快而跳过命中 payload page 的 encoded/decoded CRC。
- 不在 v3 flat directory 上声称已经实现根→叶分级定位。

## 非目标

本 ADR 不改变 segment/Run/Manifest/WAL 格式，不实现分页目录、远程对象存储、按需 authority directory、进程外 scrub scheduler、网络 readiness policy 或新 I/O backend。它只建立后续分级目录之前可独立验证的启动 payload 延迟读取边界。

## 实施证据

设计提交为 `283679f`，manifest-bound reader/Run/storage/metrics 与可复现基准提交为 `9e96e97`，HDD 组内单调偏移读取修正为 `7122a8b`，管理 verify 全文件 scrub 为 `a9d5136`。逐项正确性、损坏、完整门禁、持久 ext4 30 对 Raw/adaptive 数据、SHA-256 与未关闭边界见 [Storage 延迟打开验证记录](../STORAGE_DEFERRED_OPEN_VERIFICATION.md)。
