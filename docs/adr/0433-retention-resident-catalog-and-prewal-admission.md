# ADR-0433：Retention历史常驻预算与提交前准入

状态：实现候选已接线，首批15项L1通过；恢复补充及L2/strict待验。基线72b279b1。
完整原始生产目标不变。

## 顺序与必要性

读取控制面已交付，但Catalog的BTreeMap、config、descriptor及artifact/failure
堆数据没有父费用；register/Ready/fail可能在WAL提交后分配失败。
先关闭这条持久写路径的内存前置，再接register/build/activate/rollback/scrub/
cancel/reclaim控制面与Ready前发布恢复。现有durable模型/format不变，
不开放缺少恢复证明的成功写接口，不按原人员/时间阶段缩减交付目标。

本单元覆盖Catalog长期所有权、三种可能扩展堆数据的变更、Engine pre-WAL
及startup/verify回放；不是只做一个未接入的memory SPI。后续完整控制面
仍须短提交gate、租约、publication/Ready恢复及取消耐久计量。

## 模块与资源设计

- catalog/memory.rs：StoredRecord借用Deref/DerefMut保持现有只读遍历与固定字段
  转换；每条记录拥有不可Clone的MemoryReservation。保留Reclaimed tombstone/
  Failed配置时费用不释放，最后实际Catalog owner退出才归还。度量为分配所有权
  保守估计，不是RSS或物理空间证明。
- 堆估计checked计算实际Vec/String/ProviderId capacity、capability BTreeSet，
  artifact三个digest和authority digest、failure String，并保守覆盖BTree节点/
  allocator envelope；不能只按序列化长度、活跃条数或逻辑config长度收费。
  节点上界绑定当前工具链，跨架构使用size_of，不编码x64固定字节数。
  当前标准库B=6，非root至少5项；元数据预付一个16-slot root envelope，
  每条记录另付该envelope的1/4，覆盖1/5占用界及额外候选所有权。
  capability树同样按root+entry计费，不对每条记录重复收费整个目录root。
- Catalog::with_memory使用显式父链子池；Default仅为独立有界嵌入式账户，
  Engine实际初始化/verify必须用ResourceGovernor原retained父链，不能走Default。
  identity元数据通过Arc<Retained<()>>持有，残留cursor/prepared owner不提前退款。
- 共通catalog_scan Cursor/Progress/Request增加身份所有者类型参数I=()，
  保留Arc指针身份校验，不克隆I。Retention使用Retained<()>；Index维持默认类型。
  导出RetentionReclamationProgress别名，避免Engine依赖费用实现类型。
  这是共通所有权扩展而非wire变更；L2增加全部共通扫描与Index Catalog消费者。
- catalog/prepared.rs：对象不可外部构造、不可Clone，绑定Catalog identity、
  revision、完整新record及预计算summary。prepare_register/prepare_ready/
  prepare_failed先验证合法状态/冻结身份/summary，再收费并clone候选。
  旧记录与替换候选共存的峰值均收费；apply只核对身份/revision并移交已收费
  所有权，不再次申请父额度、不重新clone大config。丢弃/过期prepared无状态变化
  且退款；不能把prepared当作跨进程/WAL wire或绕过commit gate的能力。
- 旧register/publish_ready/mark_ready/mark_failed保留兼容薄包装并走同一准备/
  消费原语。activate/rollback/reclaim/discard只改固定字段，维持原费用。
  现有raw get/active/records显式clone仍属调用方输出所有权，不宣称本单元已
  治理所有调用方/RSS；公共紧凑page继续用原专属费用。

## Engine与耐久边界

独立engine/retention_catalog_admission.rs匹配Register/Publish/Fail三种integration
操作，复用原prefix检查并返回可选PreparedMutation。commit gate内，在Storage
prepare/WAL前完成；WAL/Storage失败会drop退款，不预改Catalog或revision。
成功后把原prepared移交apply_integration，不再进行Catalog预算准入。
校验prepared与耐久operation精确匹配；非Retention/固定字段操作不得误带。
身份/revision失败仍fence，不接受过期候选；Engine gate防止正常内部竞争。

replay没有在线prepared，必须从相同父链重新准入。RecoveryProof::restore及
verify_stream构造有父费用State，低内存失败不篡改耐久记录；错误是内存
Backpressure而非数据损坏。独立verify临时Catalog与在线Catalog同时收费，
不能临时转入独立账户或豁免历史。其他business State仍是既有未闭合所有权域。

## 验证与影响卡

L1 Catalog：实际容量大于len；精确费用/少1 byte拒绝无revision/内容变化；
register/Ready/fail/替换及Reclaimed仍收费；prepared丢弃/错Catalog/旧revision/
父竞争与耗尽后apply；overflow与最后owner/cursor退款。保留原生命周期/
分页/summary/continuation/failed/reclamation全部相关单元。

L1 Engine：先证明旧实现实际register不持有config父费用的反例失败，再用相同父池
验证pre-WAL拒绝(head/WAL/Storage/Catalog不变)、成功token在父池耗尽后应用、
WAL/Storage失败退款、真实Register→Ready→Failed→discard回放/checkpoint/verify，
restart低父预算拒绝且耐久prefix不变、读快照/backup/既有runtime消费者。
无fake持久Provider替代真正WAL/Storage路径；不提高原cap/deadline/并发。

反例先落地显式父池/metadata与startup/verify接线，暂不修改旧record mutator；
用实际Engine/WAL register断言常驻费用覆盖config，记录该候选实际失败。
这是旧记录写路径的行为反例，不把尚未存在的with_memory API编译失败当证据。

L2仅Catalog全部、相关Engine Retention/恢复/verify/资源消费者和必要故障/
进程E2E；root/lib/tests与受影响crate strict、静态、原ARM cross。
复用Rust1.98.1/GCC14.2.0/原cross、暖target、jobs2/incremental0、持久TMPDIR
及8 GiB容量保护。已运行候选冻结，绑定Cargo JSON/SHA/实际handle/命令，
保留反例及失败；不重复不受影响的各SDK/完整workspace/production。

该改变涉及恢复/父费用，稳定组合必须触发L3/N；物理HDD、原生x64/ARM64、
长期历史规模/并发压力、RSS/P99/fuzz/安全/长稳仍需实际证据。
所有文件≤3000行，Engine算法不堆回engine.rs。

## 当前反例证据

b5afa2ba父池脚手架首次因三处类型名限定遗漏编译失败，实际handle96962
exit101；修正为2b01fce9后handle9733构建成功、实际反例失败，08:07:23 UTC
终态101。实际State/WAL已到2，64 KiB配置常驻费用断言失败；不是模拟预算池。
target/verification/adr-0433.baseline-types.XXIjLo3u保存Cargo JSON、完整命令、
实际程序SHA及压缩归档；首次失败在adr-0433.baseline.8yY9HI3m保留。

9edca8d9实际handle92647于08:37:35 UTC终态0；共通新1/Catalog新8/Engine新6
均通过，含原反例、真实Storage/WAL失败退款和真实WAL提交后父池耗尽的应用。
单元未全部验收，追加原生restore函数低Catalog父额及online verify父池耗尽反例。
前者明确是实际恢复函数/原WAL，不冒充完整Database::open低全局预算认证。
标准库节点源按rustc commit 48a229cea核对B=6、split下限5及节点字段，
原始文件/SHA在admission-l1证据根；费用为保守所有权估计，不是RSS认证。
