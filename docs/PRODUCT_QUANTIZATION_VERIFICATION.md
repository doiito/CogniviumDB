# PQ、Block-OPQ 与 Binary 候选量化验证

日期：2026-09-30

设计：[ADR-0339](adr/0339-product-opq-binary-quantization.md)

状态：软件实现与本机证据通过；领域、物理介质和双原生发布门禁开放

## 已实现边界

独立 `vector-product-quantized` crate 通过 `SegmentedVectorQuantizer`、
`SegmentedVectorQuantizationModel` 与 `FixedWidthVectorCodeModel` 三个通用端口交付：

- `builtin.vector.segmented-pq8-d12`：12维子空间、256中心、每子空间8-bit码；
- `builtin.vector.segmented-opq8-d12-b48`：48维块正交Procrustes变换后使用同一PQ8码；
- `builtin.vector.segmented-binary`：共享中心、seed绑定的规范Hadamard变换、每向量scale和符号码。

PQ/OPQ训练使用按seed和ordinal选择的有界确定性样本、固定轮次Lloyd训练和f64固定顺序累加。OPQ使用
固定sweep的Jacobi特征分解与块极分解，不依赖平台BLAS。Binary中心从完整可重放source训练；编码与查询共用
同一正交变换。三个provider支持L2、L2-square、Cosine和Inner Product，Poincaré/Lorentz在准入时失败关闭。

模型和独立page均采用固定little-endian header、精确长度、全零reserved、section CRC、header CRC和完整
BLAKE3；模型保存训练/采样身份，page及prepared query绑定模型摘要。unknown version、尾随字节、错误spec、
模型错配、非有限值、非法码或资源预算少1均拒绝。所有生产实现为safe Rust，最大生产文件757行。

Engine启动时向不可替换registry注册三个provider。显式format 1.3配置已经贯通External authority训练、六文件
生成、发布、量化候选查询、FP32最终精排、`FullArtifact` scrub和数据库重启。默认配置仍使用既有RaBitQ4，
本次没有依据合成数据改变默认策略。

## 自动化证据

- crate测试：8个测试覆盖provider身份与固定码宽、确定性golden、PQ/OPQ ADC逐bit重构oracle、Binary显式
  sign-scale重构oracle、正交验证、四种metric、空模型、model/page损坏、错误prepared query、预算、source shape
  及train/open内存合同；
- Engine集成：三个provider逐一完成format 1.3 build、activate、quantized query、六文件scrub、关闭、重开、
  再查询和再scrub；
- 根库回归：423通过、0失败、12个显式opt-in测试未运行；strict Clippy、架构门禁、正式文档门禁通过；
- `aarch64-unknown-linux-gnu`在禁用依赖库NEON C后端的portable语义交叉编译通过。该结果只证明Rust代码可编译，
  不替代原生ARM64运行、NEON性能或跨机产物互读。

关键复现命令：

```bash
cargo test --locked --offline -p cognivium-vector-product-quantized --all-targets --all-features
cargo clippy --locked --offline -p cognivium-vector-product-quantized \
  --all-targets --all-features -- -D warnings
cargo test --locked --offline --lib \
  engine::paged_vector_tests::format_1_3_extensible_quantizers_build_query_scrub_and_restart \
  -- --exact
cargo check --locked --offline --target aarch64-unknown-linux-gnu \
  -p cognivium-vector-product-quantized --lib --features blake3/no_neon
```

## x86-64持久ext4 profile

原始报告：[2026-09-30-product-quantization-x86-64-persistent.json](performance-reports/2026-09-30-product-quantization-x86-64-persistent.json)

源码提交：`c2f28f8a605302c0f47ed653cbead6281f7d550f`

报告SHA-256：`a3db9bb5c109f277ac3fae9ccb518bcef701b54c43a4e38c4590420d9e00a5b5`

配置为4,096个96维确定性合成向量、8个查询、Cosine、30轮扫描；报告位于`/dev/sdd1`的ext4，测试入口
拒绝`/tmp`、`/dev/shm`、tmpfs和ramfs。FP32 authority payload为1,572,864 B：

| provider | model+codes/raw | 加上FP32 authority | scan P50 | exact P50比值 | Recall@10 | 训练时间 |
|---|---:|---:|---:|---:|---:|---:|
| PQ8-d12 | 0.08350 | 1.08350 | 157.6 µs | 0.1514 | 0.7875 | 636.1 ms |
| Block-OPQ8 | 0.09521 | 1.09521 | 165.0 µs | 0.1585 | 0.8625 | 2,181.7 ms |
| Binary | 0.05257 | 1.05257 | 930.8 µs | 0.8941 | 0.7750 | 9.7 ms |
| exact FP32 | 1.00000 | 1.00000 | 1,041.0 µs | 1.0000 | 1.0000 | — |

本数据只允许得出三点：PQ/OPQ候选扫描在该CPU合成负载上更快；OPQ在相同码宽下比PQ取得更高Recall；Binary
虽有更小候选表示，但当前portable逐bit估计速度和质量不足以成为默认。完整存储仍保留FP32 authority，因此不能把
8.35%、9.52%或5.26%误称为数据库总压缩比。单次`sync_all`延迟受共享设备波动影响，不用于算法间结论。

复现性能报告时必须使用新的持久卷绝对路径：

```bash
COGNIVIUM_BENCH_REVISION=<commit> \
COGNIVIUM_PRODUCT_QUANTIZED_PERF_REPORT=/persistent/path/new-report.json \
cargo test --locked --offline --release \
  -p cognivium-vector-product-quantized --test performance \
  persistent_product_quantization_profile -- --ignored --exact --nocapture
```

## 仍开放的生产门禁

- 冻结目标语种/领域数据集的Recall@K、NDCG、Evidence Coverage、群体切片和oversampling曲线；
- 原生x86-64与ARM64分别执行golden、互产互读、全测试、sanitizer/fuzz及30样本性能；
- 指定物理HDD/NVMe上的cold/warm、随机/顺序读取、query+rebuild干扰、尾延迟和进程RSS；
- format 1.3备份恢复与故障注入虽由算法无关公共路径覆盖，仍需为本组provider保存独立矩阵收据；
- 若profile确认ADC或Binary扫描为热点，再以独立kernel或转置码provider评估AVX2/AVX-512/NEON FastScan；
- 热层ANN已由[ADR-0340](adr/0340-segmented-whole-quantizer-adapter.md)及其
  [验证记录](HOT_VECTOR_QUANTIZER_ADAPTER_VERIFICATION.md)接入算法无关segmented-to-whole adapter，并完成三个
  显式图的Engine生命周期；独立热图领域质量、总RSS和CPU/尾延迟报告仍开放，现有候选全扫描profile不能替代该证据。

这些门禁关闭前，该需求状态保持`Partial`，三个provider只能显式启用，不能称为已完成生产认证。
