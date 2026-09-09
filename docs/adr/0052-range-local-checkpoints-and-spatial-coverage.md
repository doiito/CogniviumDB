# ADR 0052：范围局部 checkpoint 与独立提交覆盖

- 状态：Accepted；先完成本设计，再逐模块实现和验证，不代表已交付
- 日期：2026-09-10
- 关联：ADR-0028/0043/0045/0047/0048/0051、完整需求追踪矩阵

## 目标与实施顺序

范围 source 限额不能代替局部维护。整库 checkpoint 为热点更新重写大量不变 Base；本设计提供真正按完整存储 ResourceID 范围的 checkpoint，复用不受影响文件，保留全历史与独立连续提交覆盖。范围先对全部列同步推进，不把尚未实现的独立列组水位、历史 GC、热度调度或全进程预算伪装为本功能。

实施顺序：共通半开键范围/不可变规范化水位图 → 可选择行头的流式物理输入 → Manifest v5 与文件归属证明 → 局部 Base/残余 Run 写入和原子发布 → 所有维护/恢复/备份及点查接入 → 独立管理 API/CLI、指标 → 故障/并发/完整历史/E2E/性能/原生双架构门禁。每个文件继续小于 3000 行，范围算法和存储执行分离。

## 范围与水位代数

逻辑维护范围为 `[start,end)`，可使用无界端点；非空有界区间要求 start < end，使用既有完整键比较器，不构造“最大 ID”或字符串前驱。共通泛型模块不得依赖 Engine、文件、WAL 或特定 ID 类型。

不可变水位图完整分割从负无穷到正无穷的键空间。条目有范围和水位；首尾无界、相邻端点精确相接、不允许洞或重叠，相同水位的相邻条目必须合并为规范形式。空数据范围仍有覆盖水位。点定位 O(log P)，范围相交定位 O(log P + K)，更新最多引入两个边界并合并等值邻居；超过条目上限或任一相交范围水位回退时原图不变。借助共享不可变根保留旧 view。

共通图本身不提供未经验证的 Deserialize；磁盘/API wire 条目必须经完整验证后构造。数量与地址空间检查先于大分配，公开错误区分非法覆盖、回退和容量不足。不把数量限额当作整个进程的内存限额。

## 两种水位，不混为一谈

Manifest v5 在现有 Base/run 绑定之外加入规范化 `range_watermarks`。原 `base_watermark` 是全键空间已证明的统一锚点；原 `durable_delta_watermark` 是完整文件集合的连续提交前沿 D。每范围水位 W 满足 `base_watermark <= W <= D`，局部操作不把这些全局字段提高到局部最大值。

所有 Run 仍按原格式保存连续时间 coverage，从统一锚点之后一直覆盖到 D；即使没有 mutation 或某个 Run 的行全被搬到 Base，也保留空 Run 的时间证明。不能删除一个时间窗口而留下 coverage 洞。既有全局 checkpoint 可推进统一锚点并消除这些 Run；局部更新不虚构 WAL 回收资格。

v1/v2/v3/v4 打开时视为一个全空间、统一旧 base 水位的图。首次实际局部发布采用 v5；未知版本拒绝，v4 不允许偷偷携带局部语义。v5 后的全局 checkpoint/历史迁移归一为全空间同一水位，但保持 v5；原有未使用局部语义的 v4 路径不强制迁移。磁盘 ID 比较器、页 CRC、压缩、Run envelope 与端序不变。

## 唯一物理归属，不增加重复读语义

对每个物理版本 `(id,seq)`：当 `seq <= W(id)` 时它只归属于 Base；当 `seq > W(id)` 且在 D 内时只归属于 Run；D 之后的已提交版本留在唯一 memtable。局部发布保留所有 Put/Delete/type/schema/payload 和知识历史，只改变所在文件，不执行版本 GC。

选择重写实际与目标范围相交的 Base 文件；未相交 Base 原文件与 reader 直接复用。边界 Base 可以包含范围外的行，这些行按旧内容原样保留，不能因更新一个子范围删掉边界外的历史。输出始终按完整 ID 排序、Base 之间不重叠；文件可以跨多个水位区间，但每行必须符合所属范围的水位。

从相交 Run 选取目标范围内 `seq <= C` 的版本加入 Base；有搬迁的 Run 写出其余行的 residual，保留原 coverage 和 level。没有实际搬迁的 Run 复用原文件；全搬空也写出合法空 Run。残余重写可能涉及同文件的冷行，必须计入成本，不能宣称只写热点字节。保留全局连续 coverage 的方案不采用“留下重复旧 Run 并在查询临时去重”的旁路。

打开/发布检查实际行头的 Base/Run 归属，以及原有排序、文件身份、CRC/摘要和范围 source hard 限额。全局水位单一时用已有极值快路；重复发布可复用上一已验证 view 的证明：Base 在相关范围水位单调升高时仍有效，Run 仅在相关范围水位未变且文件身份一致时复用。相关水位或文件变化则重新校验，不用未持久化提示跳过证明。

## 流式执行与性能约束

新增可复用的物理 merge 输入选择契约，以行头判断保留/搬迁后再物化 payload；不带选择条件的既有流式快路不变。Base 重写只读取涉及的 Base 和被搬迁的 Run payload；residual 读取剩余 payload。两次方向扫描可能重复读取 metadata 或共享 payload 页，实际 source/page/extent 计数必须报告，不能声称所有页只读一次。

writer 复用已有分段编码、group/cache 限额、输出空间准入和发布器，统一分配本 generation 的文件 ordinal，不能多次从 ordinal=0 覆盖先前输出。局部操作对输入文件数、累计 encoded bytes、输出文件数和 Manifest 条目数做预检及执行中 checked 限额；失败时不放宽预算。选择性编码、残余重写、验证与 fsync 都计入局部维护耗时。全进程 RSS/governor 是独立未完成门禁。

范围 source 计数应排除某范围中 `run.coverage_end <= W` 的已物化来源；空 Run 不占键范围来源，但继续占提交 coverage。依次在水位分区内计算实际 reader 区间峰值，避免一次复制 P×N 个键端点；分区互不相交，取各分区最大值。同一规则用于 freeze/merge 预测与实际 view 验证，不能仅修改查询计数。查询先定位 W，旧 Run 短路不新增每查询数组。

对于 `snapshot <= W(id)` 的点查，唯一物理归属还证明所有残余 Run 行均晚于该快照；因此跨过 W 的 Run 也可整体短路，而不必读取其 metadata 才发现没有可见行。此优化依赖打开/发布时的实际归属证明，不能仅信任 Manifest 声明。

## 提交顺序与失败边界

局部 checkpoint 的目标 C 不超过当前已提交 head。核心物化操作只在 `C <= D` 上执行，绝不先保存半个事务范围后宣称整次提交已文件持久化。若 C 在 memtable 中，先尝试受预算约束的全局 freeze；已有范围压力阻止 freeze 时，可先对本范围现有 D 执行一次合法局部物化，再重试 freeze，仍失败返回明确背压。成功的前缀维护不因后一步失败而回滚。

维护锁/owned prepared gate 保护输入 generation；固定输入与目标，构造新文件，深度验证并 fsync，再验证完整新 Manifest/view，原子发布 Manifest，安装内存 view。没有成功发布的输出由正常 orphan 机制处理；旧读者/备份 pin 旧文件，不立即回收。任何可预见错误和预算拒绝不得发布不完整 view。

全局 checkpoint 不得小于任一已推进局部水位；否则会撤销已经搬迁的历史版本，必须返回 checkpoint regression。日常全局 head checkpoint 和历史增补可以统一所有范围，使用物理唯一归属后的原有 merge 语义，无需引入重复版本容忍。

## API、运维与兼容

局部返回独立 receipt：requested range/target、实际范围水位、global base anchor、完整 durable frontier、generation/digest 与维护计数；不得复用只有一个 `commit_seq` 的全局 Checkpoint 结果来暗示 WAL 安全截断。Storage SPI 对不支持的 provider 显式报 unsupported，不能悄悄做整库 checkpoint。

管理 API/CLI 明确接受完整内部存储键范围，而不是把未经 tenant/namespace 编码的公开对象 ID 当作物理范围；不新增绕过鉴权的 HTTP 管理入口。指标包含复用/重写 Base、Run、输入/输出/搬迁行和 bytes、最大缓冲估计、覆盖分区数、水位及拒绝原因，不输出敏感键。备份固定同一 v5 Manifest 和精确文件集合，verify、恢复与新旧快照必须使用相同覆盖解释。

## 必需验证

- 共通图：无界、空/非法范围、相接端点、Unicode、多个范围重叠推进、任一点回退拒绝、规范化和条目预算；逐离散键/提交的独立 oracle、共享旧图不变。
- 格式：v1-v4 兼容与 v5 round-trip；洞、重叠、非规范邻居、W 超前/低于锚点、未知字段/版本、Base/Run 错误归属、空 Run coverage、伪造绑定拒绝。
- 数据：不相交冷 Base 文件身份不变；跨边界/空数据范围、长历史、Delete/重建/type/schema、部分 Run/全搬空/未来提交、反复局部再全局、历史增补、重开与全类型 scan，逐完整物理行对拍。
- 原子性：预算/磁盘满/输出写入和发布各故障点、CAS 与 pending permit、并发旧 reader、backup lease、orphan/reclaim；冻结背压与 WAL/head/幂等不变。
- 性能：同数据与 durability 的全局/局部对照，显式计残余 Run 重写、边界放大、全部 CRC/解压/验证/同步、30 样本和不利结果；冷热/偏斜/空更新/长历史/超缓存后续矩阵不删减。
- 原生 x64/ARM64、auto/portable CRC × Raw/adaptive、过滤 Off/On、v5 双向备份互读和 fail-closed 工具门禁均需通过。本设计或共通模块单测不代表局部 checkpoint 已交付。
