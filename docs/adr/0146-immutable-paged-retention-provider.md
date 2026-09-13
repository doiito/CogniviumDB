# ADR-0146：不可变分页Retention Provider与查询内存准入

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0059、0067～0069、0134～0145

## 问题

八文件Retention generation已经能够从磁盘权威快照构建、完整校验、原子发布并以VerifiedRange重开，但尚未成为
`RetentionProvider`。若直接把底层range cursor接到worker，会留下四类生产缺口：Manifest与Provider descriptor可能错配；
tree root及查询extent的堆内存没有统一父账户；dependency sink可能在后续发现越界或损坏前已收到部分输出；base-only
generation可能被Catalog错误声明为已追到新的durable head。

## 决策

### 1. 不可变、强绑定打开

`PagedRetentionProvider::open`只接受Store校验过的`ArtifactRangeSnapshot`，并同时绑定：

- Provider ID、格式major/minor、generation与config digest；
- Manifest base/delta watermark与四个tree/data header；
- DueSchedule、三类反向依赖、PersistentGeneration及FullArtifactScrub六项能力；
- 恰好八个规范文件及其仍存活的range snapshot lease。

当前格式只接受`base_seq == delta_seq`。Provider本身不伪造delta overlay，也不把旧base提升到新head。

### 2. 打开与operation内存计划

内存计划使用checked arithmetic，按配置硬上限而非当前样本大小计算：

- retained：四个已解码root的entry目录、完整键容量和分配开销；
- open peak：全部retained root加一个最大encoded root/header及解码过渡区；
- range peak：连续encoded extent、逐页decoded wire、record目录、完整字符串所有权、locator键、tree相邻节点和临时键；
- result peak：due page或dependency集合的类型化对象、字符串及排序空间；
- verify peak：四个relationship reader root、单文件对discover/proof以及range峰值。

打开时先预留open peak，再进行任何Artifact I/O；成功后收缩为retained并由Provider生命周期持有。每次Provider方法先预留
对应operation peak，随后才创建codec session和发起tree/data I/O。codec session、Artifact source及hash buffer继续通过各自
真实owner在同一父账户计费，计划不重复冒充这些owner。

### 3. 查询语义与失败原子性

`due_artifacts`使用`(tenant, retention_until, artifact_id)`的exclusive continuation直接形成lower bound，跳过legal hold，
返回前调用共通合同校验。请求limit必须非零且不超过Provider硬帽。

`dependencies`固定执行Chunk、Evidence、Claim范围；Evidence只作为Claim反查桥接，不对外输出。所有Chunk/Claim先在
`max_dependencies`内有界收集，Claim按公共API规范顺序排序并拒绝重复，然后执行完整合同校验，最后才调用外部sink。
因此容量、格式、CRC、codec、I/O、deadline或候选预算失败不会产生sink部分副作用；只有sink自身失败可以留下已明确接受的前缀。

`verify`重新执行Manifest强摘要、四个完整文件对及schedule驱动关系证明，并映射成`RetentionVerificationReport`；
它不把尚未完成的Engine历史URI/digest真实性校验隐藏为Catalog freshness。

### 4. Catalog边界

本阶段交付可查询、可校验的不可变base Provider，但不接Engine Ready/Active Catalog。只有后续base+delta apply、从base到
durable head的连续追平、authority cross-check和CAS激活全部完成后，Catalog才能发布新鲜watermark。worker也不能绕过该门禁。

## 模块拆分

- `retention-paged/provider/config.rs`：公开配置、身份及硬帽验证；
- `retention-paged/provider/memory.rs`：跨架构checked内存计划；
- `retention-paged/provider/table.rs`：不可变tree/data reader组合；
- `retention-paged/provider/implementation.rs`：RetentionProvider语义适配；
- `retention-paged/publication/tests.rs`：在持久文件系统上覆盖发布、绑定、预算、查询、sink原子性及完整校验闭环。

每个生产文件保持在3,000行以内，Provider不依赖Engine内部状态或具体本地Store实现。

## 验收

1. 持久文件系统build→scrub→publish→VerifiedRange→Provider open→due/dependencies/verify闭环通过；
2. descriptor、格式、generation、config digest、watermark、能力或八文件集合错配均失败关闭；
3. open内存少1字节时在任何range source调用前拒绝且父账户归零；
4. due continuation、legal hold、tenant/cutoff/limit和candidate预算与内存oracle一致；
5. dependency上限、重复、排序、snapshot、sink失败与后页损坏不会被静默降级；
6. operation内存不足在新增tree/data payload I/O前拒绝，成功/错误/unwind后只保留Provider retained charge；
7. verify报告页/字节/artifact/dependency并要求FullArtifact；
8. 全workspace、strict Clippy、正式文档、架构、production fault/E2E与3,000行门禁通过；
9. 原生x86-64/ARM64互开及物理HDD cold/warm并发报告完成前不关闭对应硬门禁。

## 不采用

- 不将八文件一次性读入内存；
- 不让Provider自行猜测或抬升durable head；
- 不在完成整个dependency请求验证前调用外部sink；
- 不以配置了内存数字替代checked、单owner的父账户reservation；
- 不因现有CRC SIMD或LZ4实现可用就默认启用未经目标介质消融的I/O后端。
