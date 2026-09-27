# 向量分区基础验证记录

日期：2026-09-27
状态：Foundation complete；分页format 1.3与生产激活未完成

## 交付边界

本轮实现ADR-0298实施顺序的第一项基础能力：

- provider-neutral、对象安全的`VectorPartitioner`/`VectorPartitionModel` SPI和不可替换registry；
- provider、格式、metric、dimension与模型BLAKE3摘要共同绑定的opaque prepared query；
- L2/Cosine portable deterministic centroid provider，以及稳定的`(distance, ordinal)`探测顺序；
- 固定seed、与批次无关、最多`max_training_vectors`条的流式priority sample；
- 规范little-endian v1.0模型、固定128字节header、header/payload IEEE CRC和完整工件摘要；
- 固定16字节locality key；训练、打开驻留内存与assign/probe候选工作量合同。

分区SPI独立于量化SPI，存储provider无需理解算法私有模型。查询`nprobe`不合法、prepared query
来自另一模型、维度或数值非法、候选预算不足及工件任一受保护字节损坏均返回稳定错误；不会静默
缩小探测范围。Cosine训练与查询拒绝零向量。空训练集产生唯一规范模型并保持可打开。

## 自动验证

本轮定向命令：

```text
cargo test -p cognivium-vector-partition-centroid -p cognivium-index-api --all-features --no-fail-fast
cargo clippy -p cognivium-vector-partition-centroid --all-targets --all-features -- -D warnings
cargo clippy -p cognivium-index-api --all-targets --all-features -- -D warnings
```

结果：`index-api` 31项、centroid provider 7项全部通过，strict Clippy通过。测试覆盖registry不替换、
规范shape、同source重复训练逐字节相同、固定golden摘要、采样上限、L2/Cosine、分群结果、稳定探测、
预算恰好/少1、模型错配、非法nprobe、零Cosine向量、header/payload损坏、空source、错误source ordinal、
打开内存声明覆盖实际驻留以及模型完整复核。

全工作区`cargo clippy --workspace --all-targets --all-features -- -D warnings`通过。全工作区测试的全部
新模块及其余target通过；一个既有External sort测试在并行故障矩阵负载下超过其10秒deadline，随后
以相同features隔离精确复跑在0.41秒通过。该现象记录为测试调度抖动，不改写deadline或放宽断言。
ARM64 GNU交叉检查使用纯Rust摘要路径通过；本机缺少ARM64 C/NEON sysroot，默认摘要构建路径因此
不能替代后续原生ARM64执行与工件互换门禁。

固定L2 fixture的模型BLAKE3为：

```text
78f9c4cf8a6ad49bce0bd985b2b0f961f7c38932b4da95bfa5b1e419228bf29e
```

## 尚未关闭的门禁

该结果不代表分区冷层已可用。format 1.3的partition directory与point-route、locality/locator双
External sort、同分区连续FP32/量化码发射、按分区查询、显式rerank、overlay、全量双向scrub、
Store/Runtime/Engine生命周期、随机格式fuzz、百万级RSS和故障矩阵仍待实现。随后还必须完成领域
Recall/NDCG、最终FP32 score逐bit、原生x86-64/ARM64工件互换，以及独占物理HDD cold/warm/mixed
和重建干扰的至少30个平衡样本。完成前默认writer/query不启用该能力，也不据此启用新的SIMD、
Direct I/O或`io_uring`。
