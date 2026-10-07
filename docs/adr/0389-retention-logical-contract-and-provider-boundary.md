# ADR-0389：Retention 逻辑合同下沉与 Provider 边界

- 状态：Partial；逻辑模型 `5d15a885`、受治理准备/lineage/mutable SPI `ca62a535` 专项通过；工厂及完整公开生命周期仍待实现
- 日期：2026-10-07
- 前置：ADR-0387 第3步；审查源码 `59457c3b`
- 工作方式：独立工作树推进，不改动正在验收的主线或共享其 target

## 1. 现有耦合与目标

四表 key/value/record、record source、delta batch 与 lineage 仍定义在 retention-paged。
Engine 的纯权威投影因此必须依赖分页实现；catch-up 直接调用 RetentionDeltaStore 的
AVL 内存计划，无法替换不同的增量算法。只给旧类型加第二个名字不能解决依赖方向。

本设计落实 ADR-0387 的逻辑合同与算法分离，目标仍包括受治理的 mutable SPI、工厂注册表、
分页 adapter 和 Engine 实际接线。先迁移同一份逻辑实现和真实使用者，再接可变实例及工厂；
阶段性的类型迁移不能记为整个公开生命周期完成，也不能为尚未实现的接口添加假成功。

## 2. 规范逻辑模型：先行迁移合同

1. retention-api 新增 canonical 模块，拥有 RetentionTable/Key/Record、四类 Value、
   key/value 上限及唯一规范编码。分页页、树、locator、codec、外排 shape/plan 留在
   retention-paged；API 不依赖 page-codec、index-api、persistent-map 或物理制品实现。
2. 规范 key 的零字节转义、终止符、正数时间序、大端整数、record major=1、bool 0/1、
   字符串硬上限、table/key 一致性、尾字节拒绝均保持原样。现有稳定错误码保持原值，
   不为名称去耦而改变调用方可观察的错误分类；后续错误命名调整须独立评估。
3. Reader 与整数/字符串编码内核仅保留一份，放入 canonical::wire 供本族跨 crate 复用。
   该模块不包含页头、CRC、codec、locator、文件 offset 或树算法；分页 format::bytes
   仅窄范围 re-export，不复制第二套编码器，也不增加 heap、unsafe 或虚假 SIMD 分支。
4. canonical 的三个逻辑 prefix helper 对分页 range 使用者公开；分页原路径继续 re-export。
   这是 Rust 模块迁移，不增加旧数据库 reader/writer，不改变持久格式或 generation 身份。
5. Record cursor/source、带 Deadline 的 visitor/sink 以及 DeltaMutation/DeltaBatch 下沉到
   retention-api::source/delta。布尔 sink 的 false 仍表示正常停止，Err 原样向上传递；
   source 不能把消费者停止改成继续扫描。物理 DataPageLocatorSource 保留在分页层。
6. Engine source/delta 投影实际改为 import retention-api；既有 External profiler 仍在
   分页 adapter 范围，直到工厂接入后才由 Engine 移除。不能声称此时 Engine 已完全去耦。

## 3. 增量与 lineage 的后续实现合同

RetentionMutableProvider 扩展读 SPI，提供 base/watermark/lineage、父预算身份、
最大原子 batch、apply 工作内存计划和 all-or-error apply；Engine 不再询问 AVL 高度。
预算计划必须覆盖既有 canonical 准备、重复 key 检查、排序、字符串和持久节点 path-copy。
准备对象持有同一父池 reservation，不能把 Vec 与 charge 分离；禁止为方便迁移创建孤立预算。

lineage 的域分隔串、base、前一 digest、previous/commit、mutation count、按(table,key)排序、
Put/Delete 标签和规范 key/value 字节保持完全一致。新 helper 不重复编码和 clone 全 batch；
先 canonical prepare，再同时供 lineage 和 provider apply 消费。空 batch 也推进连续水位和摘要。
Lineage 与 watermark 放入同一不可伪造的进程内值，不能公开从任意原始 digest 构造 verified token。
这不是 ADR-0387 的 verified-prefix authority 证明，不能据此跳过历史校验或磁盘 scrub。

先为旧实现冻结固定四表、混合 Put/Delete、空 batch、排序不变性和边界 golden，再迁移；
错误 sequence、重复 key、future record、非法编码、预算不足时，不得改变任何已发布快照。
旧 snapshot 保留节点的 reservation 直到最后引用释放；提供第二个独立测试算法证明 SPI 不依赖 AVL。

## 4. 工厂与 Engine 接线的后续实现合同

新 retention-runtime 只依赖逻辑 API、共通预算和 ArtifactStore/外排合同，不依赖 retention-paged。
冻结 registry 最多64个可信工厂；重复注册拒绝且不替换，未知 ID/格式/能力或非规范 options
在 I/O 之前失败。PreparedRetentionBuild 拥有固定 source 和不可变身份/内存/容量计划，
不能把 provider-specific shape 或字符串 switch 搬到 Engine。

分页 adapter 负责现有八文件计划、发布和 FullArtifact；受治理 instance 持有父预算和制品 pin，
Engine runtime/state 与 catch-up 使用实际 SPI 实例。先证明 Ready/Retired/Active 打开前提，
不通过临时伪造 Active 状态调用旧 opener。公开 control、lease、失败代、HTTP/SDK/MCP 仍按
ADR-0387 后续步骤交付，不在本次基础迁移中暴露未接通的管理 API。

## 5. 模块与门禁

```text
retention-api/canonical/{mod,wire,key,record,tests}
retention-api/{source,delta}/...
retention-paged/format/{bytes,key,record}  仅转发共享逻辑
retention-paged/build/external/source    使用通用 visitor，保留物理 shape
Engine/retention_projection/{source,delta} -> retention-api
retention-runtime/{registry,plan,admission,build,open}  后续依赖中立工厂
```

API 全组件和真实分页 golden/树/外排/overlay/发布测试必须一起通过；新增测试至少覆盖：
四表全部固定 key/value hex、中文/NUL、极值/非法 UTF-8/布尔/截断/尾字节、独立 API source
的 cursor 与 visitor、sink 停止及错误、旧分页路径与新 API 是同一 Rust 类型，且页摘要不变。
新增架构门禁禁止 API 反向引用物理 crate，并禁止纯 Engine source/delta 回到分页类型。
每文件小于3000行；固定 Rust1.98.1/GCC14.2.0、独立 target、持久测试数据与8 GiB保护不变。

对每个实际交付阶段执行 fmt、strict Clippy、相关组件和 Engine 回归、ARM64交叉及静态门禁。
交叉不等于原生；迁移不等于性能优化，原内存/工作量、物理HDD、双原生、目录性能和长稳门禁不关闭。
该工作树测试不冒充正在运行的主线组合结果；合并后必须重新验证新的软件组合。

## 6. 实施与完成记录

先提交本文。随后按依赖顺序实施规范模型/source/batch 的实际下沉，准备/lineage/mutable SPI，
最后工厂和 Engine 接线；每步记录实现、未完成项和真实测试证据。
规范模型/source/batch及Engine纯权威投影已由 `5d15a885` 实际下沉，API13项、分页73项、
跨crate合同2项、Engine回归17项、严格Clippy/ARM64交叉和静态/工具门禁通过；
见[逻辑专项](../RETENTION_LOGICAL_CONTRACT_VERIFICATION.md)。随后 `ca62a535` 交付受治理准备、
lineage、mutable SPI和实际catch-up/提交同步接线；API20/分页80/跨crate2/Engine18及
严格Clippy/交叉/静态/工具门禁通过，见[增量专项](../RETENTION_DELTA_SPI_VERIFICATION.md)。
工厂、实例全动态装配及完整公开生命周期未交付；未合入主线，不记作完整新组合通过。

### 迁移审查补充：共享 Reader 的诊断边界

首轮逻辑迁移组件12项、分页73项、跨crate合同2项通过，但严格Clippy于06:39:54 UTC退出101：
Reader 从模块私有变为跨crate共享后缺少 Debug。该编译门禁失败保留，不压低 lint 级别。
先冻结修正合同：Reader 的 Debug 仅输出输入长度和当前位置，不输出原始 key/value bytes，
避免简单 derive 新增数据外泄面。新增诊断测试验证前进前后的位置及敏感内容不出现，再完整复测。
此补充不修改编码、解码或运行时资源合同；原始证据为 `target/verification/adr-0389/logical.xPM0eA/`。

## 7. 第二步细化：受治理准备、lineage 与可变 SPI

实施前冻结以下细节，不以抽象接口代替真实接线：

1. `delta/{prepare,lineage,mutable}` 分别负责规范准备、纯摘要和对象安全接口。
   `PreparedRetentionDeltaBatch` 不可 Clone，字段私有，拥有规范 mutation 数组和同一父池的
   reservation。先校验数量/连续序号、checked 计算上界、reserve，再编码/解码/分配。
   Debug 只输出序号、条数和预算，不泄漏 tenant/key/value。零 mutation 不分配但仍推进摘要。
2. 准备按 `(table, encoded_key)` 原地 unstable sort，相邻检查重复 key，移除额外 BTreeSet
   和重复 key 副本；唯一 key 下顺序与旧摘要一致。预算保留双 key 临时空间、规范 record、
   三个最大字符串、value 和分配开销；不因去掉集合而立即收紧原保守上界。
   每条编码、排序前后、摘要和发布前检查 Deadline；排序是有界同步工作，不承诺硬实时抢占。
3. lineage 只接收已准备 batch，保持旧域分隔、字段长度和摘要字节；先在旧 store 冻结
   四表 Put、混合 Delete/Put、空提交和 u64 边界 golden，再改实现。state 只保存一个
   lineage 值，由它派生 watermark，不提供从任意 digest 构造 lineage 的入口。
4. batch 仅暴露只读条目和消费式 visitor。消费期间 reservation 全程存活，visitor 将
   key/record 保留到回调之外前必须取得目标预算；分页实现以 PersistentMap 的
   reserve-before-publish 承接所有权，不复制整批。失败销毁 shadow，旧 root/lineage
   和旧 snapshot 不变；旧 snapshot 的节点收费在最后引用释放前一直保留。
5. 对象安全 `RetentionDeltaTarget` 只提供 base/watermark/lineage、父池身份、最大批数、
   apply_prepared 和 verify_delta，不暴露 AVL、页或具体 config。`RetentionMutableProvider`
   扩展读 Provider 并返回该 target。分页 store/overlay 实现真实接口；Engine catch-up 和
   提交同步实际使用它。工厂/注册表及已安装实例的全动态装配仍是下一步，不预记完成。
6. apply_prepared 拒绝不同父池和超限 batch，try_write 忙返回 RETENTION_DELTA_BUSY，
   poison 不掩盖。锁内复核连续水位、deadline和条数，更新 shadow 后最后检查 deadline，
   只在成功时一次发布；原 apply 便捷入口使用同一准备内核和无额外期限，不保留第二套算法。
7. catch-up 保留从 base 到 fixed head 的全部 durable authority/lineage 校验；每次投影
   只准备一次，同时供 expected lineage 和目标 apply 消费。准备自己收费，投影与
   durable key 批另行收费，既不绕过父池，也不重复预留第二份规范准备。
8. 增加独立排序数组测试 target，通过 dyn 接口对拍四表、连续批、空批、撤销/覆盖及摘要；
   实际分页补充父池不匹配、过期/锁忙/中途内存失败、快照所有权和消费期间预算测试。
   固定 golden、相关组件、Engine retention 回归、全 workspace strict Clippy、交叉和
   静态门禁全部重验；不把准备次数减少当作已量化性能收益，不改变物理介质/双原生门禁。

### 第二步审查修订：提交后锁竞争不可误判为持久同步故障

首轮内核专项 `kernel.vk67aE` 已通过 API19/分页77/跨crate2/Engine17、严格Clippy、
交叉和静态/工具门禁。代码复核发现 Engine projection_sync 对任何提交后同步错误都会
fence runtime 和 readiness；将原无期限 apply 的等待改为立即 Busy，会把普通读锁竞争
变成不必要的故障。以下修订取代第7节第6条对所有调用统一 try_write 的规定：

- 有期限的候选/追平 apply 使用 try_write，竞争返回 Busy，过期返回 DeadlineExceeded。
- 无期限的已提交同步保留原 write 等待；取得锁后仍复核序号和 poison，不能忙时跳过同步、
  假报成功、回滚 WAL 或重放两次。新增实际读写线程反例，先证明首轮实现错误，再修正。
- Engine 旧/新权威投影的双份保守 scratch 公式提取为共享 helper；catch-up 复用该 helper，
  提交同步也须在投影前取得同一父池 reservation。规范准备独立拥有一次 charge，
  长驻节点独立承接；不是新建预算账户，也不抬高配置总额。

首轮通过仅覆盖原专项，不抵消本次发现的并发缺陷；修订后全部专项重新验证。

### 预算与错误分类补充

有限期限 Busy 必须设置 retryable=true，使既有 Engine 转换返回 Backpressure，而不是把
正常准入竞争包装为 Corruption。规范准备的长期 heap 估计必须包含 encoded key 自身的
一次分配开销：它不属于 record 字符串分配，也不是 PersistentMap 的 Retained/Arc 节点
头部。Put 和 tombstone 都按“key容量 + record字符串容量 + (字符串数+1)×共通分配开销”
计算，再由持久节点层追加自己的结构开销。准备暂态的保守上界不收紧、父池总额不增加。
先补两个独立反例检查 retryable 和 Put/Delete 下界，再修复并重跑完整专项。
