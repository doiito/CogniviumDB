# ADR 0300：Store-owned受治理可寻址临时工件

- 状态：Accepted并已实现
- 日期：2026-09-28
- 关联：ADR-0144、ADR-0292、ADR-0299

## 问题

通用workspace此前只提供顺序`Write` emitter。大部分不可变文件适合单遍写入，但B+tree一类格式需要在
私有构建阶段回填header、叶链或索引locator，并在交付给后续构建阶段前顺序回读计算强摘要。把完整
文件放入`Vec<u8>`会令内存随工件增长；让Provider取得真实路径则会绕过Store的命名空间、设备I/O、
容量、故障清理与发布原子性。

## 决策

`index-api`新增对象安全的`ArtifactSeekableFileEmitter`。它只声明最大字节数，并取得实现
`Read+Write+Seek+Debug`的`ArtifactReadWriteSeek`，不取得路径、文件句柄类型或Store内部状态。
`ArtifactBuildWorkspace::write_seekable_scratch`是独立能力；不支持它的实现使用稳定的
`ARTIFACT_SEEKABLE_SCRATCH_UNSUPPORTED`失败，而不能隐式退化为全量内存缓冲。

本地Store在创建命名空间或执行I/O前，将emitter最大值纳入冻结的scratch、并存workspace、文件数和
单文件上限。能力只创建在Store-owned staging目录中，使用共享设备governor处理读、写和seek。
包装器维护当前位置与已写高水位：写结束不得超过声明上限，只允许在已写区内回填或定位到EOF，禁止
通过稀疏洞规避物理容量与摘要成本。

emitter成功后，Store flush并从EOF取得真实长度，再从offset 0以固定64 KiB窗口完整回读并计算BLAKE3。
高水位、真实EOF和后续重开摘要必须一致，才返回普通`ScratchArtifact`。从这一步起，后续阶段只使用
受治理`ArtifactByteSource`；seekable scratch仍不是final，也不获得绕过final顺序写、耐久sync、语义
scrub、Manifest绑定或原子安装的权限。

scratch转final使用共通`VerifiedArtifactCopyEmitter`：构造时绑定`ArtifactFile`声明与source长度，发射时
以固定64 KiB窗口按offset递增读取、同步计算BLAKE3并顺序写入，完整摘要不符即失败且不能重复消费。
这只证明字节身份，不能替代Provider的结构或语义scrub；调用方必须先完成所需语义证明，并在final
重开后再次验证。copy窗口是固定构建scratch，必须计入上层构建内存边界。

任何emitter错误、越界、读回错误或合同不一致都会删除当前文件；Error/unwind/进程退出的其余残留由
既有OwnedStaging恢复协议回收。普通scratch与seekable scratch共用ID、峰值、文件数、打开/删除及I/O
收据记账，避免形成第二套生命周期。

## 模块与可复用性

- `index-api/artifact_build.rs`只定义最小端口；
- `index-api/external_build.rs`提供workspace能力与稳定不支持语义；
- `index-api/tracked_workspace.rs`复用同一计划、峰值和实际字节核算；
- `resource-governor/stream_io.rs`让同一个受治理包装器组合`Read+Write+Seek`；
- `index-artifact-local/emitter_io.rs`只负责范围和高水位；
- `index-artifact-local/external_workspace.rs`负责Store所有权、摘要和生命周期；
- 具体索引只提供格式emitter，不感知本地文件系统。

该能力面向所有需要有限回填的工件，不绑定某一种索引算法。Provider必须先有规范shape计划，并应在
scratch完成后通过range source执行格式级结构验证，再顺序生成final。

## 门禁

- 普通与seekable scratch必须共享计划准入、峰值和清理语义；
- 覆盖回填可见性、最终readback、最大值、禁止稀疏洞、重复消费及不支持实现；
- 覆盖scratch到final的长度/摘要绑定、分块顺序读取、源错误、摘要漂移与重复消费；
- 覆盖Error、panic、进程退出、ENOSPC/短写/短读、摘要损坏和旧generation保持可读；
- strict Clippy、safe Rust、单文件3,000行、x86-64与ARM64编译/原生消费均为硬门禁；
- 性能证据必须来自持久工作盘，tmpfs结果不得用作HDD结论。

## 结果

需要回填的索引可保持磁盘有界构建，而无需全量驻留内存或暴露路径。代价是scratch成功交付前增加一次
完整顺序读回；这是强摘要、真实EOF与写后可读性的明确验证成本，必须计入I/O计划和性能收据。
