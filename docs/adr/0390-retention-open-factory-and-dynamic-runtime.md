# ADR-0390：Retention 打开工厂与动态运行时装配

- 状态：打开工厂与动态Active装配已实现`08d23376`，专项通过；完整公开生命周期未完成
- 日期：2026-10-07
- 前置：ADR-0387 第3步、ADR-0389 `ca62a535`；审查基线 `e64c619e`

## 1. 目标与交付顺序

增量 SPI 已接入，但 Engine 的 open/config/state 仍引用分页类型，已安装句柄仍是具体 Arc。
本步先实现真实打开工厂、冻结注册表和动态 Active 实例；不是只加一个未使用 trait。
随后继续构建工厂/固定源计划、Ready/Retired候选控制和共通lease，再贯通公开生命周期。
这些后续项不能用本步打开成功替代，也不提前开放生产profile或管理API。

## 2. 模块与依赖

- 新 `retention-runtime` 仅依赖 common/types/retention-api/index-api，不依赖分页、Catalog、
  page-codec 或 Engine。分为 factory、registry、open；每文件保持3000行以内。
- `retention-api::delta::RetentionDeltaLimits` 保存算法中立的 entry/batch/overlay 硬界。
  分页 config 显式转换并补充自己的 AVL 检查；Engine config 不再返回分页配置。
- `retention-paged::factory` 实现真正的分页打开计划，封装配置解析、codec、页内存计划、
  base open、delta 构造与 FullArtifact scrub。只有 composition 模块注入分页工厂和资源。
- Engine state/open/config 使用注册表与 `Arc<dyn RetentionMutableProvider>`；catch-up沿用
  ADR-0389 的逻辑接口，不增加 provider 字符串分支。启动、恢复及提交同步都走真实新路径。

## 3. 注册与预算所有权

注册 builder 在分配最多64个工厂槽位前预留同一父池内存；factory的自有metadata由自身
构造器先收费。重复ID、超过64、不同父池先拒绝且不替换已有条目。freeze消费builder，
产生无注册/替换方法的immutable registry；二分查找最多64项，不扫描Catalog。

PreparedOpen 拥有私有算法计划、不可变 descriptor/base/limits/deadline 和准备期reservation，
不可Clone。规范配置最大64 KiB；解析/规范重编码与descriptor/计划元数据先收费。
不同算法较大的私有计划必须自行向同一父池额外reserve，不得在factory内创建孤立预算。
Debug不打印配置payload；规范配置摘要、格式/能力和计划身份在制品I/O前复核。

prepare与消费open之间允许其他操作占用预算，因此open在实际ArtifactStore调用前还须
复核当前可用峰值；这个瞬时probe不承诺阻止随后竞争，实际各阶段仍必须reserve并失败关闭。
新增“prepare成功后被其他操作占用”的反例，要求拒绝且ArtifactStore调用数保持零。

通用内存计划区分 base retained、open aggregate peak 和 operation scratch；分页适配器
计入overlay读/校验scratch。可用内存预检是当前时点准入，不是假称长期占有整个peak：
实际base、codec session和delta节点沿用各自父池reservation，并随对象/快照生命周期释放。
不能为了通用包装再次预留同一份持久节点或建立不相通的codec预算。准备期和旧active的
收费也在同一池内，重开重叠不足明确失败，旧实例保持可用。

## 4. 冻结打开计划与实际验证

接口为 RetentionOpenFactory / RetentionOpenAlgorithm，注册表的PreparedRetentionOpen
负责共通执行。prepare无文件I/O，只允许有界CPU/内存工作，并使用调用者同一Deadline。
消费open时ResourceBudget的deadline不得晚于冻结期限，不能通过换预算延长期限。

执行顺序：

1. 验证非零generation/base、六项必要能力、配置大小与摘要、已注册ID、工厂父池和算法计划。
2. 在任何文件访问之前验证authority base、Manifest摘要格式、非零总字节和FullArtifact收据。
3. 以共通保留namespace/key打开range snapshot。验证实际Manifest的key、provider、格式、
   descriptor/config摘要、base-only watermark和声明总字节；不接受另一个代际的文件。
4. 算法plan消费snapshot、执行一次真正FullArtifact。通用层检查返回descriptor、水位、
   delta父池/批上限/初始lineage、retained估计和实际校验收据不弱于发布收据。
   不再重复扫描一次全部制品；插件是编译期可信代码，不能仅靠布尔值宣称不可信插件安全。
5. Engine以原固定authority head追平，复核Catalog身份后安装；当前Active状态验证仍严格保留。
   不把Ready/Retired伪装Active，也不新增没有真实调用方的假控制成功。

任何失败释放本次准备与候选所有权，不移除旧active、不修改Catalog或持久格式。已有range
snapshot仍由真实provider持有，不从wrapper泄出可绕过所有权的裸对象。

## 5. 现有保护与仍未实现的保护

当前artifact reader拥有文件/内存句柄，但这不是跨index/backup的原子回收lease。后续共通
lease必须位于共享artifact资源层；不得在此新建Retention私有表后宣称回收安全。公开reclaim
继续不开放；备份覆盖复制全程的commit guard不移除。完整GovernedRetentionInstance的
lease/verified-prefix/build计划待同一生命周期交付，不添加成功的空占位。

本步新增注册表常驻收费是实际新增所有权。旧“打开失败后父池归零”测试改为“回到注册表
基线、销毁注册表后归零”，并验证旧active仍持有收费；不得删除资源释放断言。

## 6. 验证要求

注册表测试覆盖空/单/64/65、重复不替换、不同预算、未知ID、缺能力、非规范配置、plan
身份/内存漂移、deadline延长、错误Manifest和失败释放；注入工厂仅证明边界，不冒充第二个
生产算法。实际分页/Engine回归证明FullArtifact→catch-up→install→复用无第二次open，
未知算法/codec和预算不足在ArtifactStore/authority I/O前失败。

保持所有key/lineage/page golden，重跑runtime/API/paged组件、Engine retention、严格Clippy、
架构/正式文档/工具和固定GCC ARM64交叉检查。新crate和manifest变更须检查Cargo.lock只新增
本地依赖，不升级已有三方版本。随后合并后的完整workspace/production/SDK/ABI/E2E另行验收。
性能配对、物理HDD、原生ARM64/互换、RSS/P99、安全及长稳仍未关闭。

## 7. 返回实例合同与反例补充

首轮组件108项和严格Clippy通过，Engine为18通过/1失败：新增准入夹具误用
格式禁止的codec ID 0，未到达目标断言。改用已注册的内置codec，不放宽格式校验。
原失败链 `target/verification/adr-0390.faRAEE/checked.ByaXF2/` 原样保留。

审查发现返回实例只对照retained估计，未对照operation peak。两项都必须不大于冻结
计划；只调用一次memory_estimate，错误原样传播。先增加操作峰值超计划反例，确认旧
路径会错误接纳，再实现拒绝。独立测试模块注入各类返回身份、水位、父池、批上限、
lineage、内存与校验收据漂移，逐项验证失败释放；合法结果验证准备收费释放和实例收费
延续至最后一个Arc销毁，且通用层不再次调用verify。注入对象仅验证包装合同，不冒充
可查询/可持久化的第二个生产provider；真实分页全流程继续由Engine集成回归覆盖。

实现与原失败/最终130项专项、严格Clippy和ARM64交叉证据见
[打开工厂验证](../RETENTION_OPEN_FACTORY_VERIFICATION.md)。已随`39ab5add`合入主线，
新组合按[集成计划](../INTEGRATION_0390_VERIFICATION.md)另验，不移记其他源码整链。
