# ADR-0150：耐久Retention Catalog事件与恢复边界

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0134、ADR-0144、ADR-0147～0149

## 问题

ADR-0149交付了独立Retention Catalog状态机与连续追平内核，但Catalog尚未进入Engine统一WAL。若只把Catalog保存在
进程内存，重启会丢失Ready/Active/Retired真相；若复用通用Index Catalog的`advance_all`，普通业务提交又会在没有
真实overlay证明时伪造Retention连续覆盖。

Catalog耐久化还必须区分不可变代际元数据和易失运行态。WAL可以证明某个代际已经发布、验证、激活或回收，却不能
证明重启后的内存delta已经重建；后者必须从base authority binding重新追平并验证后才安装。

## 决策

### 1. 独立的显式WAL事件

统一Integration durable record新增六类Retention事件：注册Building、发布Ready、标记Failed、Activation、Rollback和
Reclamation。事件直接携带Retention专用强类型，不借用通用Index generation类型。

- Building必须从空generation开始，并冻结descriptor、provider config及build target；
- Ready既允许原子的一步发布，也允许把同一Building变为Ready，但后者的descriptor、config和target不得漂移；
- Failed只允许从Building或Ready进入，并保存有界稳定失败码；
- Activation/Rollback携带`expected_active`结果和`verified_through`，两者必须等于该WAL commit；
- Reclamation携带排序去重后的generation集合，且事件commit必须与WAL commit一致。

所有事件在DurableRecord内部commit、WAL物理序号、LocalStorage authority row和Catalog转换之间交叉校验。恢复按原始
commit顺序重放同一转换；错误CAS、代际倒退、状态跳跃、摘要漂移或事件字段不一致均按持久损坏失败关闭。

### 2. 不自动推进Retention watermark

`State.catalog`分别拥有通用Index Catalog和Retention Catalog。`apply_durable_record`仍可按原合同推进通用索引，但
普通Knowledge、Management、Resource及非Retention Integration提交不得调用任何Retention watermark推进方法。
只有Activation或Rollback事件可以把目标generation认证到自身commit；Ready watermark保持构建/追平时明确提交的值。

因此一次普通业务提交后允许出现`catalog.active.delta_seq < durable_head`。这表示Active runtime需要追平，不表示Catalog
损坏，也不得通过修改Catalog掩盖。

### 3. 事件应用的原子性

Retention Catalog每个转换先完成全部输入、当前Active CAS、目标状态和artifact绑定验证，再修改锁内状态。Engine事件
应用先验证WAL commit与事件commit，再调用一次转换；转换失败不得留下半个Retired/Active/Reclaimed集合。

一步Ready发布和Building到Ready共用相同FullArtifact、Manifest/publication摘要、authority binding及生产能力校验。
Building到Ready还逐字段核对被冻结的descriptor、provider config与target，避免后台构建替换配置。

### 4. 恢复、checkpoint与备份

Retention事件使用既有统一WAL、recovery pack和LocalStorage durable-record authority，不创建第二套日志。checkpoint、
backup/restore及WAL裁剪因此自然保留Catalog事件；重放后的Catalog必须与未checkpoint的完整WAL重放结果相同。

本ADR只恢复耐久Catalog，不在`State`中序列化内存delta、页cache、file handle或lease。后续runtime open流程必须：

1. 从Active record定位不可变artifact并完成FullArtifact验证；
2. 从record的authority base binding重建delta到固定durable head；
3. 核对source chain、delta lineage和四表完整性；
4. 最后一次性安装Active handle；失败则保持不可用/精确安全路径，绝不伪造Catalog watermark。

### 5. HDD与跨架构边界

Catalog事件是小型顺序WAL记录，不另做随机写日志。CRC、压缩和同步继续复用统一WAL、recovery pack、page-codec与设备
governor，避免重复实现校验算法。SIMD仅由共通CRC/codec runtime能力选择；io_uring、Direct I/O仍需真实物理HDD A/B及
x86-64/ARM64安全fallback证明，本ADR不改变默认I/O路径。

## 模块拆分

- `model.rs`：仅声明稳定WAL wire variant和Retention强类型别名；
- `engine/state/catalog.rs`：只拥有两个互不自动耦合的Catalog；
- `engine/retention_catalog.rs`：Retention事件一致性与Catalog转换；
- `engine/retention_catalog_tests.rs`：持久目录、checkpoint、重启和负向重放测试；
- runtime、artifact open、逐提交同步和worker继续放入后续独立模块，禁止回填到`engine.rs`。

所有生产文件继续保持在3,000行以内。

## 验收

1. 六类事件均有稳定JSON往返和严格字段/commit交叉校验；
2. 一步Ready及Building→Ready均可恢复，冻结字段漂移失败且原Building不变；
3. Activation、Rollback和多代Reclamation的CAS/状态转换重启前后完全一致；
4. 普通提交不会推进Active Retention watermark；
5. checkpoint前后加WAL tail，再backup/restore，Catalog结果与完整重放一致；
6. 非连续commit、错误事件commit、非法摘要/能力、重复或倒退generation均失败关闭；
7. strict Clippy、workspace、production fault/E2E、正式文档和文件行数门禁通过；
8. runtime安装、worker与物理HDD/原生ARM64认证仍保持显式开放门禁。

## 不采用

- 不把Retention记录塞入通用Index Catalog；
- 不在每个普通commit上自动更新Retention Catalog watermark；
- 不把易失delta树或file handle序列化进WAL；
- 不新增旁路日志或单独的fsync协议；
- 不以Catalog已恢复替代runtime已追平的证明。
