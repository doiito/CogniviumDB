# ADR 0382：绑定实际构建产物的稀疏发布配置验收

- 状态：Partial / artifact binding implemented; optimized fixed-backup pilot passed; full combination interrupted for disk capacity
- 日期：2026-10-06
- 前置：ADR-0381的启用臂固定重建/65窗口与完整主库/soak通过；默认关闭臂debug重建仍失败

## 问题和目标

同一3dcd1a97源码、head1495备份与60秒/4 GiB下，debug/test关闭臂61.429秒失败，
启用臂31.508秒完成256条。后者复用恢复阶段的128条投影，不是全冷性能。
必须先取得production优化配置的同规模结果，再决定是否调整模型后端、线程或默认缓存策略。
release优化测试harness与实际panic-abort服务制品分别记账，不把profile名字当作服务SLA证据。

现有部分SDK/ABI/E2E/benchmark入口写死target/production，而验收使用共享CARGO_TARGET_DIR。
这可能运行另一目录里的旧制品，或根本找不到刚构建的制品；不得以复制/软链接掩盖身份。
先修正共通验收基础设施，再执行新完整软件链；不改数据库格式、预算或产品默认策略。

## 模块设计

新增scripts/lib/cargo-artifacts.sh及独立流式JSON解析器，统一调用Cargo build或test --no-run，
并从compiler-artifact消息选择目标的实际executable或同一FFI产物消息内的so/a所在目录。
不自行拼接target目录，不根据文件存在猜测当前产物，不回退到旧路径。
筛选目标name、kind及profile.test；只能有一个有效目标，允许同一完整候选重复，
不同候选、非法JSON、超长行、相对/带控制字符路径、缺少成功build-finished均失败关闭。
Cargo非零退出即使先输出合法artifact也必须失败；解析器stdout只有一个路径，诊断走stderr。
仅工具胶水使用Python，数据库/模型推理与已有Rust接口不变。

共通函数保留--locked/--offline、调用者选择的profile/target，正确保留含空格路径和argv边界。
二进制默认构建正常产品features，不悄悄开启fault-injection；测试harness可显式all-features，
两者分别记录。链接ABI时-L和rpath也使用同一实际so/a目录，不只修改执行路径。
SDK/daemon/MCP E2E、portable backup、主E2E的sourced子脚本、两个benchmark与MCP配置门禁共用入口。
测试数据/日志仍由现有独立目录管理，不把外部target目录当作可删除的测试根。

源码门禁禁止这些入口重新硬编码target/production，解析器/管道单元测试加入gate-tools检查。
验证默认/共享/含空格目录、无关目标、重复冲突、test与bin区分、坏JSON、空结果、构建失败但
先有artifact及完整FFI双库绑定；另用真实离线小Cargo项目验证路径选择，不以mock代替真实Cargo合同。

## 发布配置性能实验

先在固定源码编译production优化的soak测试harness，记录源码/dirty、实际路径与SHA256、
架构、Rust/GCC、profile、模型/native/pipeline身份、磁盘类型及可用空间。
试运行一对关闭与恢复填充后启用臂；独立恢复原备份，不复用已发布generation3的数据库。
沿用原断言、60秒/4 GiB、256条、线程/session/batch上限；失败现场/日志保留，不截掉失败样本。
记录wall/source、四阶段、forward批数与输入数、命中/未命中、父池逻辑峰值；
/usr/bin/time若记录maxRSS，须标为包括初始化/恢复的整个子进程峰值，而不是操作窗口增量。

一对是验证实验可行性的pilot，不输出P95/P99或稳定加速倍率。后续至少30个AB/BA交替样本对，
超时样本作为删失/失败保留，不能仅对成功样本宣称总体SLA。启用臂冷cache/清理退化由producer
专项验证，但固定Engine夹具恢复会填充cache，因此不能标为enabled全冷generation；
全冷场景须另有明确输入和缓存状态证据。禁止全机drop_caches，不把OS页缓存冷暖混同模型结果缓存。
当前ext4 Virtual Disk仅持久介质功能证据，不关闭物理HDD、原生ARM64、独占主机RSS/尾延迟门禁。

## 组合门禁及决策

对当前分支依次执行全workspace/all-target/all-feature测试、production全目标/特性构建、
五语言SDK/C ABI、真实模型HTTP以及SDK/daemon/MCP E2E；必须等待各阶段终态。
实际服务/ABI的正常features制品由共通入口显式构建，不用all-feature故障探针冒充正常服务。
软件链与独立性能pilot分开记账，任一通过不能覆盖另一失败。
现有关闭臂debug失败不回写；若production优化仍失败，依据同次四阶段证据继续先设计再优化。
若通过，也不能豁免debug回归或提前默认开启缓存。合并、默认配置、生产认证分别决策。
物理HDD、双原生/互换、领域质量、真实服务RSS/P99、长期故障/长稳及独立安全门禁仍开放，
execution_ready保持false。空间不足时保留证据并停止对应构建，不自动清理共享产物或用户文件。

## pilot后的实验细化（正式重复采样前）

现有Fixture为每个测试创建独立bundle副本，部署路径进入LearnedSparseRuntimeConfig摘要。
因此本轮单对pilot虽然模型内容/预算/源备份相同，仍不能标为只改变缓存开关的严格对照。
后续正式重复夹具先实现并单测以下合同，再执行至少30对：

1. 每对只准备一次经过完整pin校验的私有bundle，两个Database使用独立恢复目录，
   但使用同一bundle/native路径与完整model/pipeline。模型会话与结果缓存仍各自新建。
2. 先构造两臂LearnedSparseRuntimeConfig，移除唯一允许差异的document_reuse策略后逐字段相等；
   保留两份真实完整摘要，不伪造统一摘要。数据库隔离路径在外层RuntimeRoots另外记录。
3. Typed样本数严格有界、AB/BA按对交替；pilot与正式至少30对分别标识，不从1对推断尾延迟。
4. 单臂失败输出稳定错误码与已完成阶段/工作量，继续记录另一臂；不得只保留成功样本。
   任一失败保留该对现场，汇总后整体门禁失败。独立恢复和资源归零为每臂必检条件。
5. 对照仍是disabled与recovery-populated缓存；启用全冷generation须另外明确定义缓存状态，
   不新增仅为跑分服务的公开Engine缓存清理API，不借用/改写另一数据库的缓存值。
6. 每条收据绑定源码、实际测试程序SHA256、profile、架构、源snapshot、两份配置摘要、
   model/pipeline/native身份、期限/内存、缓存状态与完整/失败结果，正式报告拒绝混合来源。
