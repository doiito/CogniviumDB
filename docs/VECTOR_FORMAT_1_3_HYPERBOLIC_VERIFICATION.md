# Format 1.3 双曲向量精确基线验证

日期：2026-09-28
设计：[ADR-0323](adr/0323-format-1-3-hyperbolic-exact-baseline.md)

## 交付边界

- `VectorPartitioningSpec`和`VectorQuantizationSpec`用`curvature_bits`保存canonical IEEE-754身份；欧氏metric强制
  `1.0`，双曲metric强制有限正曲率及有限倒数；
- partitioner与quantizer capability对L2、Cosine、L2-square、Inner Product、Poincaré和Lorentz逐项声明，
  planner仍只调用SPI，不识别provider名称；
- `builtin.vector.partition.single`始终assign/probe partition 0，不裁剪候选；四个确定性随机投影只产生16字节
  locality key，不参与排名；
- `builtin.vector.segmented-exact-fp32`的固定宽度code为canonical little-endian FP32，候选估计直接复用
  `vector-metric`精确距离并报告零误差及等于距离的已证明下界；
- 两个provider的model/page artifact执行精确长度、metric/曲率/seed/model摘要、CRC、BLAKE3和全零reserved验证，
  source ordinal、shape、非法几何、prepared-query错配和每record候选预算均失败关闭；
- format 1.3 runtime补齐quantized records/pages/extents/bytes计数，性能实验可区分候选扫描与FP32重排I/O。

## 自动化证据

provider单元测试覆盖Poincaré/Lorentz训练、确定性artifact、fixed code与独立page精确一致、曲率错配、模型/page
单bit损坏、非法双曲坐标和预算少1。分页集成测试把两种metric通过生产external builder写成恰好六个payload，再经
`LocalArtifactStore`和`IndexMemoryRuntime::open_range`重开；查询完整排序逐bit等于统一精确oracle，metrics证明实际读取
全部候选code，overlay仍由FP32语义遮蔽。Engine测试再从真实Claim authority构建、激活format 1.3，完成检索、六文件
FullArtifact scrub、进程内关闭及数据库重启重开。

测试目录由`tempdir_in(current_dir)`创建在仓库所在持久文件系统，不使用`/tmp`或`/dev/shm`。功能测试不冒充
physical HDD cold-read或原生ARM64运行证据。

## 已知代价与开放门禁

exact-FP32候选文件接近增加一份未压缩向量，single partition会扫描目标tenant的全部base记录；超越函数仍比L2/dot昂贵。
该组合是无召回损失的发布正确性fallback，不是大规模双曲ANN的最终性能形态。可替换的多分区/切空间provider只有在领域
金标Recall/NDCG、双原生数值差分、持久物理HDD I/O与长期RSS门禁通过后才能启用。软件组合故障矩阵已由ADR-0324
关闭；format 1.3的默认切换仍受ADR-0320的双原生和物理非功能门禁约束。
