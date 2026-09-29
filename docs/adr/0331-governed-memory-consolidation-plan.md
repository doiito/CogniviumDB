# ADR 0331：Memory 巩固两遍计划与父内存治理

- 状态：Implemented Core；64×256完整事务、物理HDD、受控RSS与双原生认证保持开放
- 日期：2026-09-29
- 依赖：ADR-0330、WAL 单帧 64 MiB 合同、进程 retained-memory 父池

## 背景

一次巩固最多读取64个来源，每个来源最多256条feedback，每条feedback又可引用32个Evidence。现有实现先把
feedback引用、主体、receipt和evidence ID聚合到普通`Vec`/`BTreeSet`，再生成proof JSON缓冲并进入通用提交。
这个过程虽然有数量和deadline边界，却没有在大分配前进入process retained-memory父池；重复Evidence也可能先产生
大量临时副本。另一方面，WAL frame只接受最多64 MiB payload，但通用提交当前在WAL编码时才发现超限，之前已经准备
authority-storage mutation。

## 决策

1. 新增独立`memory_consolidation_memory_hard_bytes`子池，默认512 MiB，必须非零且不大于process
   retained-memory父池。CLI和环境变量分别为`--memory-consolidation-memory-bytes`与
   `COGNIVIUM_MEMORY_CONSOLIDATION_MEMORY_BYTES`。
2. 巩固使用两遍只读计划。第一遍只验证来源/策略并以checked arithmetic累计feedback、receipt、evidence引用数量和
   字节；除最多64项的固定source ordinal外，不建立与数据量同阶的集合。第二遍只能在scratch额度成功后建立引用集合，
   对receipt/evidence按借用字符串去重，计算唯一输出形状，再把reservation增长到完整构建峰值。
3. 计划覆盖feedback引用排序、去重表、两份source引用、最终proof/Memory所有权、提交期record clone、最大合法WAL
   编码buffer及固定开销。所有乘加均checked；溢出或父池不足返回可重试
   `MEMORY_CONSOLIDATION_MEMORY`，且不得写Storage、WAL、audit、Outbox或幂等目录。
4. proof digest改用`serde_json::to_writer`直接写入BLAKE3 sink，不再保留与proof大小同阶的临时JSON `Vec`。
   输出ID只在额度成功后克隆；重复Evidence/receipt不产生重复拥有字符串。
5. 通用提交在`prepare_storage_record`之前对完整`DurableRecord`执行无缓冲精确JSON计数。超过WAL公开的
   `MAX_FRAME_PAYLOAD_BYTES`按输入过大拒绝；计数失败同样不得触碰Storage或WAL。WAL编码仍保留自身上限校验，形成
   Engine前置门禁与底层防线。
6. recovery/replay复用同一确定性策略核并逐字段比较持久record；ADR-0332已将回放输入改为借用持久record，直接比较
   每个字段，不再复制content/text/source或构造第二份期望record。proof及content规范JSON摘要均直接写入BLAKE3 sink。
   回放仍会物化一次规范ID集合；ADR-0333已把该工作集接入独立replay child和process retained-memory父池，不受在线
   操作额度影响。Engine State、JSON解码对象和全启动RSS仍是独立治理项，任一操作子池不得被宣称为全进程RSS上限。
7. 指标公开当前/峰值/上限、admission、rejection、last/max required bytes；静止时`used`必须归零。幂等重放在计划和
   准入之前返回，低额度不得破坏已提交key的重放能力。

## 模块边界

- `engine/memory_consolidation_plan.rs`只负责领域只读扫描、checked形状计划和受额度约束的materialization；
- `engine/memory_consolidation_memory.rs`只负责父池reservation与低基数指标，不了解Memory策略；
- `engine/memory_consolidation.rs`保留策略入口、proof和原子提交编排；
- `wal`公开单帧payload合同，Engine通用提交负责写前精确计数，底层writer继续独立复核；
- 任一生产Rust文件继续尽量不超过3,000行。

## 验收

1. 最小、重复Evidence及最大256-feedback目标的计划可确定重放，proof与既有oracle逐字节一致；
2. 低子池额度在Storage/WAL/head/audit/Outbox/idempotency变化前返回
   `MEMORY_CONSOLIDATION_MEMORY`，reservation归零，提高额度后同key可成功；
3. WAL超限门禁在authority prepare前拒绝，并由独立计数/边界测试证明`limit`接受、`limit+1`拒绝；
4. 成功、策略拒绝、deadline、内存拒绝、序列化错误和WAL错误后`used`均回到并发基线；
5. metrics、CLI/env、旧配置serde默认、文档、x86-64/ARM64编译门禁和持久盘E2E同步更新；
6. 64×256 resident计划必须以production profile、持久非tmpfs报告路径和30样本P95/P99验证；完整事务的WAL/Storage/
   fsync、持续写入干扰、受控RSS/cgroup、物理HDD和原生双架构实测单独出具证据前继续保持发布门禁开放。

## 当前证据

2026-09-29的[x86-64持久ext4报告](../performance-reports/2026-09-29-memory-consolidation-plan-x86-64-persistent-ext4.json)
覆盖64×256=16,384条feedback和524,288个Evidence引用（32个唯一ID）。30样本wall/线程CPU P95为
18.095/16.977 ms，计划峰值39,846,182 bytes，33次含warmup准入后used归零且无拒绝。测试目录和报告位于ext4，
但计时算法为resident且physical read/write bytes为0；VmHWM变化是进程级辅助量，不能当作物理HDD或精确allocator RSS。

## 结果

该设计把巩固从“数量有界但分配未治理”提升为先证明形状、再取得父额度、最后分配和提交的事务。它不改变
ADR-0330的领域策略，也不以操作级预算替代Engine State、HTTP body、allocator、内核页缓存或全进程RSS治理。
