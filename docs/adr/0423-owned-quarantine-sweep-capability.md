# ADR-0423：长期隔离清理游标的预付操作句柄

- 日期：2026-10-09
- 状态：Accepted / owned 能力及专项已实现；后台周期仍待接线
- 基线：4babe2f9，ADR-0422 有界根扫描及单树删除

## 目标及推进顺序

完整目标仍是可治理的后台公平物理回收及公开生命周期控制。本单元先消除
Database 不能保存借用式 sweep 的所有权障碍，后续按独立单元实现周期轮转、
busy/backoff、grace 配置及真实维护接线，最后对稳定组合执行 L3/N。
不能将本单元的 owned 能力宣称为后台服务已经启动或公平回收已经完成。

1. 提交本设计，定义 SPI、收费和账户边界。
2. 实现 owned factory、私有 store 操作句柄与无 I/O 进度观察。
3. 验证原 store 释放、跨线程续跑、父池拒绝及释放、错误/unwind、原账户封存。
4. 验证借用式旧合同和真实 Engine 消费者，更新追踪及实际终态。

## 现状与选择

SweepOwner 借用 LocalArtifactStore，且已有 reader、候选堆、单树计划均持有
原父费用及显式设备/操作账户；不能直接把它存入其所借用的 Database。
不以 unsafe、自引用结构、泄漏 store 或新 isolated 预算解决生命周期。

增加独立、可选的 ArtifactStore::begin_owned_quarantine_sweep，返回 Send 的
Box<dyn ArtifactQuarantineSweep + 'static>。未知适配器明确返回
ARTIFACT_OWNED_QUARANTINE_SWEEP_UNSUPPORTED，零 I/O、零工作预算消费，
不能调用旧 sweep 或借用 factory 假装具备 owned 能力。

旧借用 factory 和同步 sweep 不变：先完整验证观察到的根目录，再用 O(K)
最老候选堆选 K 项；本 owned factory 复用同一状态机与算法，不复制一套扫描。
将来公平后台扫描需要独立模式/合同，不能偷偷改变此 API 的全根最老选择。

## 私有操作句柄与资源治理

SweepOwner.store 改为私有 Borrowed / Owned 容器，统一解引用到实际 store。
Owned 保存 Box<LocalArtifactStore> 的有限操作快照，不公开 LocalArtifactStore
的 Clone，也不重新 open 或访问文件系统。快照明确复制 root、文件/代际限额、
reserve 策略、只读标记、fallback context；原 governor、capacity counters、range
metrics、ArtifactLoadMemory 及其祖先、故障控制器全部共享原句柄。
仅未使用的测试出版失败槽新建为空；清理故障 hook 必须继续共享。

创建顺序为合法参数/只读/预算预检 → 捕获原 governor → 原 reconcile pool
reserve 全部 owner/candidate/control 费用 → owned 快照额外费用 grow → root
clone 与 Box 分配。费用至少覆盖 store 结构、root 路径有界包络及分配控制空间。
拒绝必须发生在复制或 Box 分配之前，返回原 stable error，原 parent used 归还。
所有 owned 数据、reader、candidate、active plan 在最后的 reservation 之前析构。
内存费用是治理包络，不声称等于 allocator RSS 或全产品内存证明。

将转换逻辑限制在私有 owned 子模块，不能任意调用未收费的快照；struct 字段
显式初始化，让新增资源字段要求编译期重新审视共享/复制策略。

## 跨窗口及观察合同

长期所有权不延长 I/O 账户期限，也不允许替换设备域/显式账户。
创建时捕获的显式账户即使原 store 已释放，封存/过期后仍在任何元数据或
candidate 推进之前拒绝。原 base governor 没有显式绑定时，仍按既有规则解析
每个合法调用窗口的 context；不新建账户逃避累积 cap。

每次 advance 只持有该窗口的 namespace/generation 保护；原 root/candidate
identity、TreeCleanup ParentSync 续跑及 marker 最后规则不变。

新增 ArtifactQuarantineSweep::progress 纯观察方法，默认不提供虚假的收据；
实际实现必须返回自身累计状态，不获取锁、不访问 FS、不消费预算。
report 仍只统计已完成完整 parent barrier 的子树；树内已删但未完成耐久
屏障的 work 仍保留在 active 计划中，不能提前计入成功收据。
错误或 panic 后观察已完成的前缀，后台消费者将来按累计 delta 记账，
不得每个窗口重复累加整个 report。观察不清除 fenced，不代表允许重试账户。

## 验证清单与证据失效

owner：本开发单元；生产范围 index-api/quarantine_sweep、ArtifactStore 可选
factory、Local sweep store 容器及 owned 子模块；直接消费者为现有借用/sync
sweep 和 Engine 的回收/维护入口。没有修改 WAL、持久格式、默认 grace 或调度。

- L1：未知适配器拒绝；owned 建立零 FS/工作；原 store drop 后真实跨线程
  小窗口扫描/最老选择/删除；同父池共享、extra fee 拒绝及成功释放。
- L1：纯 progress 在完成/拒绝/fence/error/unwind 后观察，零新增设备操作；
  shared 故障 hook 的 RootRemoved Error/panic 续跑，只在 ParentSync 后出收据。
- L1：sealed 显式账户不能逃逸，原 store drop 不创建新域/账户；只读拒绝。
- L2：原 12 项借用根合同、旧 age/单树合同、真实 Engine 回收与无 rebuild
  maintenance 消费者；两种 feature strict、静态门禁和原 ARM64 cross。
- L3/N：后台公平周期/grace/公开控制全部接线并形成稳定批次后，执行新组合
  完整软件链及相关性能/双原生/物理 HDD/故障认证；本单元不重复全 workspace。

当前修改使 Local 的 store 容器相关结果失效，需验证同状态机的借用分支；
可选默认 factory 不改已有适配器行为，但应验证 unknown 拒绝。Root/Tree 算法
未变的共通测试不为新增 factory 重跑整个 resource-governor。Engine 不改生产
源码，验证真实调用方组合即可；不能继承旧完整产品成绩作为新 L3。

原主线 RecoveryPack 1ms fixture 与 Retired 默认并发期限的未关闭根因、旧
moved_bytes 递归 fallback、历史驻留预算、公开控制、Ready 恢复与全部 N
保持开放。execution_ready=false。

## 实际完成与后续边界

先行设计7582a428后，5daa195b实现可选 owned SPI、私有预付资源句柄及纯 progress。
handle38201于19:17:15 UTC终态0；9项新增及29项受影响/真实消费者通过，三组件
两种strict/static/原ARM64 cross通过，详见[验证](../OWNED_QUARANTINE_SWEEP_VERIFICATION.md)。
未重跑全workspace/production/全配置E2E。下一单元实现可保存owner的后台周期、
busy公平/grace和维护接线；当前不宣称后台服务完成或全产品可集成/生产就绪。
