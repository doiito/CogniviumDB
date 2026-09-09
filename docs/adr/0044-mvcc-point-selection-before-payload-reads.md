# ADR 0044：先完成点查 MVCC 选择，再读取 payload

- 状态：Accepted，待实现与验收
- 日期：2026-09-09
- 关联：ADR-0043；存储要求中的窄读取、历史正确性、HDD 读放大约束

## 问题与实施计划

目前 `visible_row_readers` 对每个 Base/Run 调用返回完整行的 `SegmentReader::visible`，再与 captured memtable 比较 commit。单个 ID 跨 row group 的历史也在每组选择后立即物化。新版本、更换类型或 tombstone 覆盖旧版本时，被覆盖的 payload 已经读取、校验、解压与分配。小数据的完整行 cache admission 还可能在第一次点查读取整个 group。

本次按以下依赖顺序交付：记录设计；增加可复用的 deferred point API；接入统一 Base/Run/memtable 点查；建立独立历史 oracle 与读取量/错误矩阵；通过真实文件工作负载、全工作区测试、双架构 CI 和 E2E 验收。此设计不替代原方案中仍未完成的类型化属性列、范围目录、全局预算、局部 checkpoint、SDK、安全治理和高可用要求。

## 接口与模块职责

`storage-columnar` 增加 `SegmentReader::visible_lazy(id, snapshot) -> Result<Option<LazyPhysicalRow>>`。点查相关实现移到 `reader/point.rs`。使用已验证的 ResourceID group directory 二分定位候选范围，再按 snapshot 排除全未来 group；v3 每个候选 group 只读取并校验连续 authority metadata。比较该 ID 所有候选 group 的可见头部，返回唯一最大 commit 的 locator，不读取 payload pages。

已有完整行 cache 的命中可返回持有 `Arc<[PhysicalRow]>` 及 row ordinal 的 deferred handle。选择阶段只复制头部，不复制 payload；point 不因 cache 容量足够而预先填充未命中 group。普通 `visible` 兼容接口继续保留，作为单 source 完整行访问及多 source eager 对照。v2 没有独立可验证页布局，使用现有完整 block 校验解码路径，兼容读取的旧格式成本单列。

`storage-delta` 将 point merge 拆到 `point.rs`，统一调用 deferred API。先比较所有 source 的候选头部以及借用的 memtable 候选，再物化一次最终 winner。memtable payload 仅在胜出时 clone。tombstone 是正常 winner，保留类型/commit 供调用者处理，其空 payload 不触发页读取；不得在选择前过滤类型或 Delete。

locator 只持有已验证 source、范围、codec/CRC 与 limits；共享完整行 handle 的 ordinal 只能由库内已验证结果构造。跨 group/source 选择过程中只保留当前 winner handle，额外 payload 内存不随版本/source 数增长。source 数已受现有存储配置约束；本次不通过提前跳过较旧 source 掩盖重复 MVCC key。

## 完整性与故障边界

- 每个返回候选必须满足 ID 相等、commit 不晚于 snapshot；所有来源顺序均得到相同结果。
- 任意两个 source 的可见候选具有相同 commit，即使均被第三个候选覆盖，仍返回 `DELTA_MERGE_CORRUPT`。用有界候选 commit 集合检测，不读取重复候选的 payload。
- 必须处理 Put→Delete→Put、A→B→A、同 ID 跨 group、未来版本、仅 memtable、混合 v2/v3 和不存在 ID。
- metadata CRC/短读错误立即返回。胜出 payload 的 CRC/解压/短读错误不能回退旧版本。被覆盖且未读取的 payload 损坏由 open/deep verify 负责；查询不假称已经扫描它。
- cache 命中沿用现有不可变文件假设和验证边界；新路径不改变磁盘格式、校验算法、写入/fsync、Manifest 或备份协议。

## 验收与性能裁决

2026-09-09 首轮 A/B 的裁决补充：无完整行缓存时，16 source、4 KiB Raw 的 eager/deferred point P95 为 131.3/48.9 µs；但完整工作集可缓存的 1 source 小数据退化明显（128 B 为 0.4/3.6 µs，4 KiB 为 0.6/5.8 µs）。因此统一 point merge 先读取各 reader 所属**数据库级 cache pool** 的已有 admission 状态：仅当每个 pool 登记的全部 group/estimated bytes 均能容纳，选用原有完整行 cache 路径；任一超预算则全组执行 deferred selection。该选择依赖统一现有硬预算，不能按每 reader 单独放大容量。`visible_lazy` 显式 API 始终遵守零 payload 选择契约。两条 merge 路径均检查全部候选的重复 commit。首次小工作集 cache 填充的读取量如实计账；raw report 将完整缓存与 deferred 模式单列，不把前者宣称为只读取胜出页。

1. 新增确定性与随机历史测试，逐 ID/每个 snapshot 与独立 `BTreeMap<(ID, commit), row>` oracle 对拍，包含不按 commit 排序的 source、跨组历史、两种压缩模式与旧格式。
2. 使用可计数/注入失败的 `ByteSource`，在 open 后清算增量，证明所有 v3 候选选择阶段 payload read 为零，正常 Put 只物化一个 winner，Delete/memtable winner 不读文件 payload；metadata/胜出 payload 损坏和短读 fail closed。
3. 已有 cache 命中避免新 source read，且不将 clone 整个 payload 用作 header 选择；100% 遍历/compaction API 的 cache 语义保持原测试约束。
4. 持久路径上的 file-backed benchmark 对比 eager/deferred 的相同 source、snapshot、ID、checksum、payload、cache 预算，覆盖 1/4/16 source、128 B/4 KiB payload、raw/adaptive、更新与删除；记录逐阶段 source/metadata/payload read bytes、calls、P50/P95/P99、30 个样本的分布与结果 digest。
5. 性能结论标注 OS cache 与虚拟盘边界。多 source point 的 payload 物化次数必须从候选数下降到至多一次，4 KiB 覆盖历史负载读量须下降；单 source 回归须测量解释。共享 runner 的延迟不作 HDD SLA。
6. 全工作区 fmt/clippy/tests、production 构建、3000 行及正式文档门禁、Raw/压缩 E2E、x86-64/ARM64 原生 CI 与双向备份测试通过。
