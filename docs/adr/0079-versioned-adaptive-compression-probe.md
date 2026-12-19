# ADR 0079：版本化自适应压缩探针与 HDD 假阴性治理

- 状态：Implemented；本机功能/CPU/持久文件门禁通过，原生 ARM64 与目标物理 HDD 认证待外部环境
- 日期：2026-09-11
- 关联：ADR-0031、0043、0048、0066、0067、0078

## 背景与问题

Columnar v3 当前用 256 个稀疏 byte sample 的基数和前 16 个 32-byte block 重复判断是否调用页 codec。它能低成本拒绝确定性高熵页，但存在已经复现的假阴性：16/32/64 KiB 的 `period=251` 输入可被低等级 Zstandard 和 LZ4 显著压缩，却因 sample 覆盖接近全部 byte 值且前 512 bytes 没有相同 32-byte block 而被写成 Raw；每四字节混入一个随机 byte、其余 byte 保持 64-byte 周期的输入也会被拒绝。恢复包采用另一条策略，对每个非空页直接调用 codec，再按最小节省回退，导致高熵页支付不必要的 session 与 encode CPU。

这两个调用方需要共用一个有界、确定、可替换的“是否值得尝试”能力，但探针只允许省略一次可能无收益的编码尝试，不能决定页是否正确、不能替代压缩后的实际长度门槛，也不能进入 reader 的完整性信任链。

## 决策

### 1. 模块与扩展边界

在独立 `page-codec` foundation 增加 object-safe `CompressionProbe` SPI、稳定 `CompressionProbeKey { id, version }` 和有界 `CompressionProbeRegistry`。内置探针使用 `(id=1, version=1)`；扩展 ID 从 1024 开始，注册表拒绝零身份、保留区 ID、重复身份、无界名称及超过 256 个实现。注册必须在 `PageCodecRuntime` 被共享前完成，生命周期与 page codec registry 相同。

Columnar 与 recovery pack 的 writer 配置分别保存 probe key；既有配置缺失该字段时使用内置 `(1,1)`。reader 不依赖 probe：持久页只记录实际采用的 codec/version、长度与 CRC，因此换探针不会扩大 reader 接受集合或绕过格式校验。库调用者可以在 runtime 中注册扩展探针并显式选择；CLI 首期只使用内置探针，不开放未经验证的动态名称。

探针不执行 I/O、不分配 heap、不持有 session，也不依赖 storage、Engine、文件系统或架构 intrinsic。Columnar、recovery pack 和未来 blob/index writer 只能依赖该共通接口，不复制各自的熵启发式。

### 2. 内置 sampled-correlation v1

算法固定为两个短路阶段，所有索引、乘加和采样位置使用 checked/有界 `usize`：

1. 少于 128 bytes 直接拒绝。从页首、约 1/3、约 2/3 和页尾各观察至多 64 个连续 byte，总计至多 256 byte；重叠位置允许重复计入但不能越界。不同 byte 不超过 144 时尝试压缩。连续小窗口避免 16/32/64 KiB 页的 64/128/256 采样步长与每四 byte 噪声位置发生系统性混叠，同时覆盖分散位置而不是只观察页首。
2. 高基数时，从页首和页尾各取至多 512-byte 窗口。以每个窗口的首个 2-byte anchor 为基准，顺序寻找同 anchor 的后续位置；每次复现形成一个候选 lag，并对该 lag 最多均匀比较 64 对 byte，至少 36 对相等才尝试。每个窗口最多验证 8 个候选，达到上限或成功即停止。随机窗口通常没有 anchor 复现，因此不清零表、不计算逐位置 hash，也不进入相关性比较。

因此最坏工作量与页大小无关：256 个 byte observation、至多 1,020 个直接 2-byte anchor 比较、至多 1,024 个相关性 byte 比较；没有二次循环、输入相关分配或大块栈清零。`period=251` 在 512-byte 窗口内复现首 anchor 并产生强相关；75% 结构化 mixed 页由分散连续窗口的低基数短路接受；随机页以高概率在 anchor 搜索后拒绝。

anchor 相等和最终相关性始终比较原 byte，不存在把 hash collision 当作重复证明的路径。窗口位置、little-endian anchor 和阈值是跨架构逻辑；x86-64/ARM64 必须对固定和随机语料得到相同决策。编译器自动向量化可以使用，禁止为了该探针加入手写 SIMD、`unsafe` 或 `target-cpu=native`。

第一版 256-entry anchor table 原型在完整 16 KiB/LZ4 随机 writer 路径的本机拒绝性运行中产生约 23.9% 均值回归，超过 5%/10% 门禁，故未作为最终算法接受。该失败数据不作为通过报告发布；以上无表方案必须重新通过同一门禁，不能以持久文件 `sync_all` 噪声代替 CPU 裁决。

### 3. 接受、回退与兼容

探针返回 `false` 时写 Raw 并增加 `compression_prescreen_rejected_pages`；返回 `true` 时才增加 `compression_attempts` 并调用配置的 codec。无论探针结论如何，只有实际 encoded length 同时满足调用方的最小节省和 expansion 规则才接受压缩，否则逐 byte 回退 Raw。

Columnar 保持至少节省 12.5% 的现有门槛；recovery pack 保持配置的绝对 byte 门槛。既有 Raw 页和所有 reader bytes 不变。既有简单重复语料仍必须生成相同 Zstandard/LZ4 golden；历史高熵 fallback 必须逐 byte 相同。探针修复会使先前误判的结构化页从 Raw 变为稳定压缩页，这是显式的 writer 选路改进，不复用或修改任何 codec 的冻结 block 语义。

metrics 同时记录 probe 调用/input bytes、prescreen rejection、codec attempt/accept/fallback/failure；必须满足：对启用压缩的 writer page，`probe_calls = prescreen_rejected + compression_attempts`，且 `compression_attempts = accepted + fallback + codec failures`。Raw 策略不调用 probe。

### 4. 资源、失败与安全

配置的 probe key 必须非零，未知 probe 在任何输出、namespace mutation 或 codec session 创建前失败。扩展实现的 panic 由现有操作边界处理，但不能被解释为 Raw fallback；成功前不发布部分文件。探针输入是调用方已经准入的页 slice，固定栈内存由有界 worker/concurrency 和线程栈预算覆盖，不另建不可回收 cache。

探针不是安全过滤器。false 只表示跳过一次优化，不能跳过 CRC、decoded length、MVCC、权限、备份或恢复校验。false positive 最多增加有界 CPU，最终长度规则仍阻止磁盘膨胀；codec 错误继续作为失败返回，不能静默写 Raw。

## 验收与性能门禁

正确性必须覆盖：0/127/128 byte 边界、单 byte、全部 256 byte、period 64/251、mixed、确定性随机、四个分散 observation 窗口、首尾 correlation 窗口、候选上限、同输入重复与多线程确定性；注册表的身份、容量、共享后注册及未知 key；Columnar/recovery pack 的 accepted/rejected/fallback/error 计账；既有 Raw/Zstandard/LZ4 digest；损坏与资源拒绝路径。

CPU component benchmark 在 production profile 下对 16/32/64 KiB 的 repeated、periodic251、mixed 和 random 各做至少 30 个交替配对样本，保存原始值和 95% 区间。必须同时报告 probe-only 与完整 encode/CRC，不能用成功压缩页掩盖随机页回归。随机页完整 writer CPU 均值回归目标不超过 5%，95% 区间上界不超过 10%；若失败则缩小窗口/候选或保留旧探针。

持久文件对照必须在 `${PERSISTENT_DIR}` 或明确的非 tmpfs 介质上使用 fresh file、`sync_all`、轮换顺序和每 case 至少 30 个样本，报告文件 bytes、write calls、process physical bytes、warm/controlled-cold 读取与 codec usage。periodic251/mixed 必须实际减少文件 bytes；随机页必须与 Raw 逐 byte 相同且不调用 codec。虚拟盘或 physical read 为零的结果不能称为物理 HDD 认证。

x86-64 与 ARM64 原生 job 都要运行 probe oracle、完整 workspace、auto/portable CRC × Raw/Zstandard/LZ4 E2E，并双向消费包含修复后结构化压缩页的备份。cross compile/QEMU 只作诊断。探针证据不授权切换 Raw 默认，也不授权 io_uring、Direct I/O、自定义 SIMD 或更高压缩等级。

## 实施顺序

1. 提交本 ADR，冻结 SPI、内置身份、算法上限、计账和性能阈值。
2. 在 `page-codec` 实现 registry/runtime/probe 与独立 oracle；先完成单元、随机差分和资源测试。
3. Columnar 与 recovery pack 接入配置、预检、usage 和兼容 digest；再扩展 CLI/E2E 配置回归。
4. 增加 probe-only、完整 encode 和持久文件 A/B；依据随机页回归裁决窗口/候选参数，不修改阈值迁就分数。
5. 更新正式运维、性能与需求追踪；原生双架构和目标物理 HDD 通过前保持显式 adaptive、默认 Raw。

## 实施与证据

SPI、注册表、runtime、Columnar/recovery pack 接入、预检、usage、兼容与随机/并发 oracle 已实现。第一版 anchor table 因随机完整 writer CPU 回归超门禁而被拒绝；最终无表算法的 6 个随机 case 均满足均值≤5%、95% 上界≤10%。period=251 持久文件减少 96.7%～98.5%，mixed 减少 15.7%～41.2%，随机页保持 Raw 且不调用 codec。三份 production 原始报告、SHA-256、完整门禁和复现命令见[自适应压缩探测器验证记录](../COMPRESSION_PROBE_VERIFICATION.md)。

本机 `${TEST_BLOCK_DEVICE}` 是 WSL2 `ROTA=1 Virtual Disk`，立即重开 physical read bytes 为零；原生 ARM64 和目标物理 HDD 的 cold/warm、超内存、维护干扰与长稳证据仍保持开放，默认压缩仍为 Raw。
