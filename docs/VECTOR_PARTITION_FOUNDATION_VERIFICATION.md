# 向量分区基础验证记录

日期：2026-09-27
状态：SPI/model/config/runtime registration foundation complete；分页format 1.3与生产激活未完成

## 交付边界

本轮实现ADR-0298实施顺序的第一项基础能力：

- provider-neutral、对象安全的`VectorPartitioner`/`VectorPartitionModel` SPI和不可替换registry；
- provider、格式、metric、dimension与模型BLAKE3摘要共同绑定的opaque prepared query；
- L2/Cosine portable deterministic centroid provider，以及稳定的`(distance, ordinal)`探测顺序；
- 固定seed、与批次无关、最多`max_training_vectors`条的流式priority sample；
- 规范little-endian v1.0模型、固定128字节header、header/payload IEEE CRC和完整工件摘要；
- 固定16字节locality key；训练、打开驻留内存与assign/probe候选工作量合同。
- 分页向量规范`partitioning`配置，覆盖provider、训练、probe、逐tenant分区、skew及point-route/
  partition-directory节点上限；`partitioning=None`不改变旧配置JSON字段集合。
- `PagedVectorResources`注入独立partitioner registry，Engine启动显式注册portable centroid；分页存储
  crate不依赖具体算法crate。
- 当前Provider版本硬闸保持1.0～1.2；带分区配置的旧descriptor与1.3 descriptor均拒绝，完整文件集未
  交付前不能生成可发布的伪1.3 Manifest。
- ADR-0304分区目录：数值ordinal复合键、双文件范围、前缀/restart叶与内部节点、256字节身份header、
  局部CRC/完整摘要与规范空文件，以及shape先行正式计划、有界流式writer、批量reader与structural
  scrub；1.3跨文件组合scrub未实现。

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

配置/注册阶段另通过4项config定向测试和1项Provider测试：覆盖旧JSON兼容、完整规范round-trip、
provider/spec映射、缺失量化、错误metric/provider、partition/nprobe/tenant/skew/node每个边界、registry
注入可发现，以及partition配置与旧format和未交付1.3的前置拒绝。数据库主库编译证明Engine内置注册
路径依赖完整；这不是完整Engine format 1.3 E2E。

分区目录的18项测试覆盖数值ordinal排序、双文件/partition边界、leaf/internal round-trip、subtree
计数、逐字节node/header损坏、身份错配、规范空文件及node/header跨架构BLAKE3 golden；另以10,000
条、40租户多层树证明正式计划上界、后序root、leaf chain、双文件无gap覆盖、nodes摘要、逐字节buffered/
streaming一致；批量reader证明候选/I/O预检、共享node、物理offset顺序、完整结果和损坏失败；顺序
structural scrub证明后序root归约、全局leaf顺序、双文件完整覆盖、计数/摘要与visitor，并覆盖gap、
乱序、计划篡改、EOF少覆盖、预算少1及重签header后的错误nodes摘要。strict Clippy、ARM64纯Rust
交叉编译、架构与正式文档门禁通过；这些测试仍不替代1.3跨文件组合scrub和真实介质I/O测试。

固定L2 fixture的模型BLAKE3为：

```text
78f9c4cf8a6ad49bce0bd985b2b0f961f7c38932b4da95bfa5b1e419228bf29e
```

## 尚未关闭的门禁

该结果不代表分区冷层已可用。point-route格式、第二External sort及独立生产pipeline内核已经实现；
partition-directory独立子系统已交付wire、流式树、reader与structural scrub，format 1.3仍缺跨文件组合scrub、locality External sort、同分区连续FP32/量化码发射、按分区查询、
显式rerank、overlay、全量双向scrub、
Store/Runtime/Engine生命周期、随机格式fuzz、百万级RSS和故障矩阵仍待实现。随后还必须完成领域
Recall/NDCG、最终FP32 score逐bit、原生x86-64/ARM64工件互换，以及独占物理HDD cold/warm/mixed
和重建干扰的至少30个平衡样本。完成前默认writer/query不启用该能力，也不据此启用新的SIMD、
Direct I/O或`io_uring`。
