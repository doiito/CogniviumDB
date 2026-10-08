# ADR-0424：后台隔离清理周期、公平候选与真实维护接线

- 日期：2026-10-09
- 状态：Accepted / opt-in 后台接线及专项已完成；完整生命周期与 L3/N 待验
- 基线：6bd057b8；ADR-0420～0423 窗口/树/根/owned 能力

## 完整目标与计划

本单元接线真正的后台 bounded purge，不能停在未调用的 SPI。随后仍须完成
公开 Retention 生命周期、持久 per-generation grace、完整账户/历史父费用及
L3/N。此前 owned 专项不作为公平服务或全产品认证。

1. 先提交本设计；复用旧状态机实现可选 background factory。
2. 实现单遍根周期、有限批次、未变更 busy 候选跳过与进度观察。
3. 在 Database 保存 owned 状态，接入已有串行 daemon index maintenance。
4. 增加独立配置/CLI 模块、正负验证及运维说明；功能稳定后针对性 L2。
5. 更新实际证据和需求追踪，稳定组合之后执行 L3/N，默认启用另行认证。

## SPI 与公平周期

增加 ArtifactStore::begin_background_quarantine_sweep，默认明确 unsupported，
不回退到旧 API。返回原账户 Send+'static owner；增加 progress.deferred_busy
累计观察次数，不当作当前 unique pending gauge。

旧 borrowed/owned/sync 全根最老 K 语义保持。新 background 模式单个 ReadDir
保留跨窗口位置及最多64项 pending；每收集 K 个合法、到期候选暂停读取，
复用原候选 Vec/heap 在批内按 age/name 排序后逐树处理，再继续原 root cursor。
不承诺跨批全局最老；观察到 EOF 才设置 scan_complete。全部批完成才 complete，
并不证明并发 additions 没有漏见或整个 namespace 已空；下个周期覆盖新增。
每个目标仍完整验证其树后才删除。background 后续 root 错误不回滚此前已完成
的合法子树；纯 progress 保留该耐久前缀，不声称所有根原子删除。

候选保护必须在 background 新树计划分配前获取。ARTIFACT_GENERATION_BUSY
且尚未实际删除时，以已消费的候选 work 记录 deferred_busy、释放未修改计划，
继续后续候选；本周期不把它反复放回队首，下周期重试。除了 busy，不跳过
identity、安全、预算、I/O 或账户错误。活跃树 reacquire busy 时仅在
TreeCleanup.progress 的 removed_members=0 且 removed_directory=false 才能
放弃未改变计划；实际删除后的 owner 必须保留，不能丢失字节或父 sync 收据。
恶意长期锁住已部分删除的树仍会阻塞这一 active 计划，需要后续独立受预算
的 in-flight scheduler；本单元不宣称解决所有对抗性公平性。

控制与候选 O(K)、目录批常量、一个树计划；不新建无界 deferred map。循环
排序/跳过/metadata/EOF/Tree 每步遵守既有累计 candidate 和 governor。
增加 TreeCleanup::progress 纯 getter，不改树算法或屏障。

## 后台配置与调度

独立 ArtifactPurgeConfig：enabled 默认 false，grace_seconds 默认31,536,000，
合法3,600..=31,536,000；window_candidates 默认256，合法1..=65,536；
batch_limit 默认16，合法1..=4096；cycle_interval_millis 默认60,000，合法
1000..=86,400,000。在任何数据库 FS 前验证配置。所有字段提供明确 CLI/env，
布尔选项只接受显式值，避免误启用；维护 interval=0 仍表示不自动启动 worker，
管理员可调用现有 maintenance API 驱动。只读实例不启动回收。

现有请求 grace 是单次 cutoff，不是已持久承诺的每代 TTL。全局 grace 是显式
管理策略；默认一年不隐含缩短最长合法窗口。管理员缩短全局配置会使旧隔离
内容更早 eligible，必须运维明确说明，不能声称已有 per-generation grace。
enabled 默认 false 是未通过新 N 前的 opt-in，不能把它当作正式默认认证完成。

每个维护 tick：先执行现有 durable debt recovery，再执行一窗 purge，即使
rebuild queue 为空；之后执行原 rebuild 流程。purge 错误保持 owner、记录实际
完成前缀和 pending attempt、返回错误，不把失败包装为维护成功。
普通 partial 是正常后台进度；原 IndexMaintenanceResponse 的 attempted/success
仍是 rebuild 结果，不新增 wire 字段、也不暗示整个 namespace 已清空。

新私有 Mutex 只保护 coordinator，不持有 State/Catalog/commit 锁跨 FS；入口
先检查并释放原 lock_commit。用 try_lock 明确 busy；panic 后只恢复私有
cursor mutex，不清 commit/WAL/Storage 健康 fence。恢复前先用纯 progress 补计
已经完成的 prefix；上次累计 report/deferred 与本次做 checked delta，成功项
只记一次到原 purged/bytes/pending metrics。

每窗 deadline 是原 default_wait 的有限期限，ResourceBudget 只有本窗有限
work 和0数据读取额度，不 refill 单树或替换 captured account。到期/封存
错误保留原 owner，不创建新 scope 逃逸。结束周期 drop owner/所有费用；完成
后及错误 retry 使用单调 Instant 退避，退避期间不创建 owner、不做 root I/O。
不会在开库时自动物理 purge，启动恢复只执行既有 durable compensation。

## 模块及验证范围

生产范围 index-api optional factory/progress；resource-governor 纯 getter；
Local mode/scan/delete/background 子模块；Engine artifact_purge/config/coordinator
模块及有限 engine.rs 入口；daemon 专用 options 模块，避免继续膨胀 engine.rs。
每个源文件保持3000行以内。没有持久格式、WAL、SDK wire 或默认期限变化。

- L1 Local：work1/7/64、单遍多批、late root error durable prefix、busy old
  不挡后续/释放后下周期实际删除、树未修改再busy和已删除不能遗失计划、
  same-parent O(K) memory、zero/sealed/read-only/unknown 拒绝及RootRemoved续跑。
- L1 Engine：配置所有边界及FS前拒绝；disabled零owner/费用/FS；空rebuild
  queue实际 purge/窗口保持、grace、cooldown、累计指标、权限/只读、私有busy。
  用实际 namespace故障hook验证 unwind 后收据与 poison 恢复，不降低期限/cap。
- L2：旧 borrowed12/owned8、实际 nested/age/进程中断、Engine durable debt及
  rebuild消费者、CLI显式配置/边界；真实daemon HTTP维护/重启/默认grace保留。
  受影响四组件两种strict、静态和原ARM64 cross；不重跑全workspace/production。
- L3/N：组合稳定后全产品软件、原生双架构/互换、物理HDD下扫描/回收/混合
  干扰的30对与RSS/P99、故障/断电、安全/长稳。新默认启用必须由这些证据支持。

失败原样保存，先重测原失败/受影响范围，夹具或lint修正不重跑已通过全部。
冻结候选及实际程序SHA绑定到真实handle终态，命令/输入/环境/编译wall分列。
原1ms及Retired并发根因、历史费用、旧fallback、公开控制和完整N仍开放，
execution_ready=false，不缩减全产品目标。

## 实际落地

按本设计以d5bf6596实施；252e5069修正独立CLI参数身份后，最终真实daemon
两项受限E2E经批准本机loopback于2026-10-08 23:34:10 UTC终态0。
新21项及59项受影响覆盖分别取得有效结果，不拼接为全产品L3；所有编译、
夹具、CLI及权限失败保留，修正只补受影响范围。见[专项证据](../BACKGROUND_ARTIFACT_PURGE_VERIFICATION.md)
及[运维边界](../BACKGROUND_ARTIFACT_PURGE.md)。默认仍显式关闭，部分删除后
长期busy的in-flight公平调度、持久逐代grace和完整生产认证未完成。
