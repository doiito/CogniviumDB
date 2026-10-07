# ADR-0394：Retention 构建工厂与发布后验证

- 状态：Partial；3d3a6fd2 已实现内部构建工厂与发布后验证，302 项专项通过；尚未合入，公开生命周期仍待完成
- 日期：2026-10-07
- 基线：d8f9cc59；延续 ADR-0391 第二步、ADR-0387 第五节

## 1. 交付目标

统一 GenerationFactory 增加真实 prepare_build，分页 adapter 封装固定源 profile、
External Sort、workspace producer 和私有 publication receipt。共通 runtime 不 downcast
物理收据、不解释分页配置；Engine 真实四表发布测试不再手工装配分页构建流程。
只有最终 ArtifactStore range 重开并 FullArtifact 后才返回只读、不可外部构造的候选。

本步骤不开放 register/build HTTP，不把一次内部构建等同于 Ready WAL 提交或生产认证。
公开接口仍以 Ready 前崩溃恢复、source/构建物理 I/O 累计限制及共享 lease 等门禁为前提。

## 2. 合同与生命周期

RetentionBuildRequest 借用 descriptor/config/完整 seed，拥有固定逻辑 source；包含 delta、
绝对 deadline 和 workspace/external scratch/合并设备/操作内存上限。同一冻结 registry
先走 prepare_open 静态配置与内存准入，检查 source 父池/head、seed 全身份和 limits，
再调用 adapter profile；不得在这些前置检查前源扫描。metadata 在调用前向同一父池收费。

prepare 返回对象安全算法及不可变公共 plan：完整 seed、authority、workspace、external
scratch/合并设备/操作内存峰值。物理私有计划持有同一固定源和真实 reservation。检查
plan 与请求/上限一致，保留 source pin 到最终验证结束；consume 时重新检查 plan、source
身份、父池、deadline 和当前可用内存，不把一次 probe 当永久容量承诺。

算法拆出 store-owned workspace producer 和 adapter-owned receipt normalizer；执行前
复核 producer workspace plan/seed。共通层调用原 publish_workspace，不复制 staging、
no-replace rename/fsync、容量治理。返回 manifest、workspace 峰值及 staging 证明均须
匹配冻结计划，normalizer 将私有收据验证为 authority/逻辑 verification/publication digest。
然后消费先前准备好的 opener，真实 open_range 和 FullArtifact，才能构造候选。

任何失败不返回候选，不删除旧 Active 或可能耐久引用的制品。发布成功而重开失败的
确切孤儿留给后续 ADR-0387 Ready 前恢复；本步骤不会自动删除或伪造 Catalog 成功。

## 3. 预算与共享设施

新增共通 SharedResourceBudget：Clone 只共享同一本候选/I/O/deadline 账本，实际借用
原 ResourceBudget 给已有同步算法；非排队锁忙/poison 失败关闭，失败后已经消耗额度
不回滚。禁止回调增加余额或延长期限，违约后 fence；不以新建/clone ResourceBudget
重新给 staging 和 reopen 各一套限额。metadata 从调用者父池收费，最后 owner 释放。

分页 workspace producer 使用这一共享校验账本，staging 与最终重开串行使用原额度。
它只覆盖已有 scrub/open 的校验工作和 I/O；固定源物理读取、sort/构建写入的跨阶段累计
I/O 尚未纳入此账本，仍须后续接入后才能公开控制面，报告不得声称全部端到端预算已闭合。
既有 DeviceIoGovernor、scratch/file/candidate 限制和 source deadline 继续执行。

分页 build services 由 composition 注入已有 ProjectionMigrationRuntime 的 ScratchRoot，
复用同一受治理 namespace 与启动 reconcile；构建排序强制 DuplicatePolicy::Reject，
不改变迁移原 policy。不新建私有临时根。只读实例不注入 build services，显式返回不可构建
错误，仍可打开现有代际。Engine composition 移至既有 scratch 初始化后，不在锁前创建目录。

## 4. 验证

共通预算：共享余额、错误保留支出、前置过期、非排队竞争、poison、回调重置/延长拒绝、
最终 owner 释放。runtime：请求/seed/source/plan/父池/producer/收据漂移、低内存/过期，
发布失败、发布后重开失败均不能产生候选；不依赖第二个假持久算法证明分页实现。

真实分页/Engine 四表固定源走 registry prepare→publish→final open→FullArtifact→原
catch-up/install/reuse 回归；空代际，source pin 释放及共享校验预算耗尽单独验证。原规范
wire、publication digest 和旧失败日志保留。严格 Clippy/固定 ARM64 交叉/静态门禁、
相关组件及 Engine 回归绑定实际产物；物理 HDD、原生双架构与性能另验。

## 5. 空代际边界（修复前补充）

检查发现 runtime 与 Catalog 仍要求 checked_pages>0，而合法空四表只有非空文件头、
零数据页。先增加真实空源 publish→final open 和 Catalog Ready 反例，再统一逻辑报告
谓词：必须 full_artifact、checked_bytes>0；零页只允许 checked_artifacts/dependencies
同时为零。实际八文件 Manifest/hash/结构验证不省略，非空却声称零页仍拒绝。
原零页负例补上非空计数，避免误把合法空代当损坏；不是取消完整验证要求。

## 6. 可信回调与所有权验证边界

SharedResourceBudget 面向编译期可信的同步算法，with_budget 为复用既有算法借出
`&mut ResourceBudget`。回调必须只通过 consume/ensure/check 消耗或检查预算，不得替换
或克隆该借用值进行独立工作。入口/出口检查能发现可观察的余额增加和期限延长，但不是
任意原生插件的隔离机制，不能发现回调内部先消费再恢复原值；禁止声称它提供恶意代码
沙箱。当前生产 staging/final-open 路径直接借用同一账本，不重置或克隆借用值。

验证补充两个真实所有权边界：外部 source owner 释放后，Prepared 仍保留 snapshot pin
直到最终验证完成；未注入 build services 的工厂在源扫描前明确拒绝构建，但能从真实
已发布代际重新打开并完整验证。两者不得通过放宽资源上限、期限或伪造成功来通过。
