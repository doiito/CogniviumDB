# Format 1.3 对抗性格式变异验证

- 日期：2026-09-28
- 设计：[ADR-0325](adr/0325-format-1-3-adversarial-mutation-gate.md)
- 范围：六文件Provider open、FullArtifact scrub、内部格式解析、跨文件一致性和外层artifact信封

## 基线与方法

测试在仓库所在持久文件系统创建真实`LocalArtifactStore`，由正式External provider从17条、64维、双tenant向量训练
portable centroid与segmented RaBitQ4模型并发布format 1.3六文件代际。健康range snapshot先完成provider open和verify；
测试随后读取这份已发布制品作为不可变基线，在内存中逐case变异。

内部格式case会重新计算变异文件的长度/BLAKE3、Manifest总长度及Manifest摘要。因此通用全文件摘要接受新的外层信封，
样本会实际进入双模型、FP32/量化数据页、Point Route、Partition Directory或它们之间的语义绑定检查。外层信封的三类
负例独立保留，不与内部格式覆盖混计。

## 固定语料

默认CI语料共2,034个case：

- 180个六文件分层单bit变异，覆盖header起始、边界、中部、分位点、payload和EOF；
- 927个header对齐字段极值变异，覆盖零、一、32位上界、64位符号边界及64位上界；
- 42个空文件、截断和扩展变异；
- 864个固定SplitMix64序列的随机bit和随机整文件替换；
- 18个缺失、重命名、额外文件与相邻格式文件互换；
- 3个Manifest摘要、总字节数和range metadata外层不一致。

每个case必须实际改变字节或拓扑、返回非空稳定错误码且不得panic。计数source把整个尝试的读取请求限制在
`max(8 MiB, 64 * mutated_artifact_bytes)`，超限尝试即使最终返回错误也会使测试失败。语料case数和规范摘要同时冻结：

```text
cases  = 2034
digest = 895b588af98dfaae56e8b06f87cc24a222a94008d04ecd8aa617a1079fe5c061
```

## 自动化证据

专项测试连续运行两次得到相同case数和摘要：

```text
cargo test -p cognivium-index-vector-paged --test format_1_3_mutation_gate
test format_1_3_adversarial_mutations_fail_closed_without_panics_or_unbounded_reads ... ok
```

专项strict Clippy通过：

```text
cargo clippy -p cognivium-index-vector-paged --test format_1_3_mutation_gate --all-features -- -D warnings
```

完整paged-vector crate（202个unit通过、2个显式性能测试ignored；4个故障矩阵与本专项通过）、工作区strict Clippy、格式、
架构和正式文档门禁均已通过。本机已安装Rust ARM64 target但没有AArch64 C sysroot/cross GCC，`blake3`与`zstd-sys`在进入
项目代码前失败，因此本地cross结果不冒充通过；仓库的`ubuntu-24.04-arm`原生CI仍以workspace all-target test/Clippy/
production build作为阻断硬门禁。

## 结论与边界

format 1.3六文件的确定性对抗变异门禁已经关闭：所有内置样本均在正式open路径失败关闭，无panic且无超限读取。这项结果
证明固定生产格式语料的广覆盖解析安全性，但不冒充长期coverage-guided fuzz服务，不证明任意未来解析分支已经穷尽，也不
替代原生ARM64互产互读、百万级RSS或物理HDD cold/warm/mixed性能认证。`preferred_format`在其余发布硬门禁完成前保持不变。
