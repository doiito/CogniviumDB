# ADR-0099：分页全文External真实链路故障矩阵

- 状态：Accepted；真实链路矩阵实现并通过
- 日期：2026-09-13
- 关联：ADR-0053、ADR-0060、ADR-0083、ADR-0089、ADR-0090、ADR-0098

## 问题与边界

本地Artifact Store已有通用builder合同、scratch/final生命周期、发布fsync/rename和panic清理测试，分页全文组件也有格式损坏、Projection低报和输出差分测试。但两组证据之间仍缺少真实组合：真实分页全文builder经过多run spill、归并、目录外排和三final发射时，工作区短读/损坏、I/O错误或unwind是否始终保持旧generation可读、新generation不可见、staging清理和资源归零。

本轮不向生产API暴露故障开关，也不在Store内加入Provider特例。测试以Provider装饰器包装真实`ExternalIndexBuilder`，再用`ArtifactBuildWorkspace`代理注入故障；生产实现仍只依赖既有可扩展SPI。通用Store发布边界矩阵继续作为fsync、rename和不确定发布的权威证据，本轮不重复伪造内核断电语义。

## 组合测试架构

```text
IndexMemoryRuntime
  -> FaultDecoratingProvider
     -> real paged-fulltext planner / profiler / builder
        -> FaultWorkspaceProxy
           -> LocalArtifactStore real staging / governed I/O / publication
```

装饰Provider只委托既有能力、配置规范化、Projection计划和builder创建；创建后将真实builder包入测试代理。Workspace代理保持原始`ScratchId`、长度、digest和emitter上界，不伪造成功receipt。故障状态按单次原子计数触发，测试结束即销毁，不能进入正式二进制配置或持久格式。

## 冻结矩阵

使用足以产生多个source spill、归并、目录run和三个final文件的确定性hot-position输入，先发布并查询一个健康旧generation。随后以不同新generation分别覆盖：

| 阶段 | 注入 | 必须结果 |
|---|---|---|
| source | 首条前错误、已消费并产生scratch后的中途错误 | 新generation不可见，source错误原样失败关闭 |
| scratch emit | 首次写前错误、emitter中途短写/错误、代表性后续写错误 | 不接受部分run，不进入可见Manifest |
| scratch read | 返回I/O短读错误、成功读取后单字节损坏 | reader以I/O或格式/CRC错误失败，不输出“修复后”结果 |
| scratch reopen | final layout前的显式open错误 | 不写出完整generation |
| scratch retire | 代表性remove错误 | builder不伪造scratch清零，Store删除整个owned staging |
| final emit | data/directory/metadata写前错误及代表性中途短写 | 三文件集合不完整时绝不发布 |
| unwind | source/scratch/final代表点panic | unwind传播，但内存和容量RAII归零，锁不被后续健康构建毒化 |

每个失败后都检查：故障generation的`contains`为false；旧generation的Manifest、VerifiedRange打开与查询摘要不变；generation目录无该新generation及`.tmp-*`残留；容量reservation和Runtime build memory为0。Runtime失败计数增加，成功逻辑量不被失败污染。最后再发布一个健康generation，证明Store、Runtime、Provider和锁均可继续使用。

## 短I/O与损坏模型

- emitter短写使用实现`Write`的有界代理：先接受确定前缀，随后返回I/O错误。它验证`write_all`传播和partial file由owned staging回收，不声称等价于掉电后设备缓存状态。
- scratch短读在`ArtifactByteSource::read_exact_at`返回`UnexpectedEof`；损坏路径先完成真实读取，再翻转一个字节并返回成功，确保格式头、页CRC、边界或文件摘要至少一层拒绝。
- 故障源保留冻结shape和Projection，只在指定`next`调用返回稳定错误；不能通过篡改shape绕过目标阶段。

## 模块化与硬门禁

故障装饰器、workspace/source代理和矩阵放在独立integration test文件，不扩大`engine.rs`或生产Provider文件。任何新增文件保持3,000行以内；生产依赖图、public API、持久格式和默认行为不变。测试只用安全Rust、固定宽度计数与平台无关字节翻转，可在x86-64和ARM64运行；CI仍要求双原生架构，当前本机结果不得代替原生ARM64。

完成门禁为目标integration test、相关crate与全工作区测试、strict Clippy、production全目标构建、架构/正式文档和E2E。故障矩阵是正确性/资源证据，不是物理HDD性能报告；I/O落在测试目录时必须位于`${PERSISTENT_DIR}`，且介质身份如实记录。

## 实施记录

- 新增独立`external_failure_matrix` integration test，共853行。测试装饰真实分页全文Provider与builder，通过workspace/source代理注入故障；没有修改生产API、持久格式或依赖方向。
- 1,000文档hot-position基线实际产生至少两个spill run。矩阵覆盖首条及产生scratch后的source错误、首次/第二次scratch写错误、scratch emitter中途错误、scratch短读、读后字节损坏、reopen、retire、data/directory/metadata写前错误、data中途写错误，共13个可恢复错误分支；另覆盖scratch阶段unwind。
- 每个可恢复错误由Runtime记录拒绝，成功source/output/final逻辑量保持基线；unwind按既有Rust边界继续传播，不伪装为普通错误计数。两类路径均保证新generation不可见、无`.tmp-*`、共享build memory与同设备容量预留归零，且旧generation VerifiedRange查询摘要不变。
- unwind之后再次验证旧generation并成功发布、打开和查询健康generation，证明Store、Runtime、Provider及锁可继续使用。目标测试、分页全文完整测试、全工作区测试与strict Clippy、production全目标构建、架构/正式文档及E2E均通过。测试目录位于仓库所在`${PERSISTENT_DIR}`持久文件系统；本矩阵不替代真实设备故障、断电或物理HDD性能认证。
