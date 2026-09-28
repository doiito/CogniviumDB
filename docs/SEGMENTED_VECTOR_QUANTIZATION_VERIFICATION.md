# 分段向量量化与分页冷扫描验证

> 历史验证说明：本文记录曾用于开发期format 1.2的算法与性能取舍。ADR-0320/0328已经删除该磁盘格式的
> 生产reader/writer；本文不代表当前产品支持1.2。共享模型SPI、量化provider、运行时内核和质量方法仍由
> format 1.3六文件路径复用，当前状态以`VECTOR_FORMAT_1_3_SINGLE_PATH_VERIFICATION.md`为准。

日期：2026-09-27。范围：ADR-0296/0297 的 provider-neutral SPI、共享模型 Extended RaBitQ
4/7-bit provider、portable model/page artifact，以及分页向量format 1.2的构建、range-open、
候选扫描和FP32精确重排。该能力已形成显式opt-in的完整软件路径；尚无领域质量与物理HDD
证据，因此本记录不宣称HDD加速或生产默认激活。

## 已验证合同

- `ReplayableVectorSource` 固定 shape，并要求每次从 ordinal 0 顺序发射；漏报、多报、乱序、
  dimension 和非有限值失败关闭。
- model 与 page 分离：中心、确定性旋转和训练计数只存在于共享 model；任意数量的有界 page
  绑定 model BLAKE3 digest，不允许页内重新训练。
- prepared query 是 model-bound 的类型安全 opaque state；中心化/旋转只做一次，page 扫描以
  零序列化、零重复解码的 downcast 复用。provider、format、dimension、metric 或 model digest
  任一不同即拒绝。
- model/page 都使用固定 little-endian header、分 section IEEE CRC 与 BLAKE3；打开先校验长度、
  shape、整数溢出、有限值、误差项和 identity，再复制常驻状态。
- 4/7-bit page 复用已经审计的 portable/Auto 查询内核。相同 model/page/query 下 AVX2 Auto
  与 portable 的全部估计和误差逐 bit 相同。
- train、model open、page build 与 page open 分别公开 peak/retained 内存合同；测试逐一证明
  实际 artifact/常驻容量不超过声明。
- registry 非替换注册，缺失 provider 与重复 provider 使用稳定错误失败关闭。
- format 1.2在原有meta/directory/page-route/FP32-data之外增加model、code-directory、
  code-route与code-data。配置字段为`None`时不序列化，旧配置JSON摘要和1.0/1.1 reader不变。
- buffered producer和External最终run都从同一可重放有序cursor训练模型，并以FP32页的记录
  分组编码码页；External workspace在读取source前冻结八文件、final bytes和内存上界。
- code route遍历一次只常驻一个有界node，物理连续码页合并为受限extent；每条估计消耗
  candidate budget，每次range read消耗I/O budget，deadline、算术溢出和内存准入失败关闭。
- 候选容量由`limit × rerank_factor`、`max_rerank_candidates`和overlay规模共同约束。候选随后
  进入既有FP32 page route重排，最终分数逐项来自authority向量；overlay插入、更新和删除不会
  被近似base遮蔽。小租户由`exact_scan_threshold`保留原精确扫描路径。
- model digest、页CRC、route fence、目录计数、artifact manifest和metadata shape在打开/扫描时
  交叉绑定；旧文件、缺文件、错provider/format/model和截断均拒绝，不静默退回低完整性模式。
- 管理`FullArtifact`除manifest全文件摘要外，还逐租户遍历码目录/码路由、打开每个provider页、
  执行受预算估计并核对route/data连续性和全局计数；查询指标独立记录量化查询、码记录、码页、
  extent与物理码字节，不与FP32 data指标混淆。
- FP32精排支持显式`rerank_max_gap_bytes`：默认0保持旧配置摘要和严格连续extent；启用时只在
  单个受限scan extent内跨越小间隙，额外字节完整消耗I/O预算并分别记录target/gap bytes，目标页
  仍逐页验证，跨过的非目标页不会参与评分。

## 自动化证据

`cargo test -p cognivium-index-api -p cognivium-vector-rabitq --all-features`覆盖SPI/provider；
`cargo test -p cognivium-index-vector-paged --all-features`当前通过80项单元测试（另有5项
需显式持久介质环境的性能测试被忽略）。新增覆盖包括L2/Cosine、65→128 padding、空/多页、一次
prepared query 跨页使用、预算少一、越界 ordinal、CRC/digest 每类损坏、错 seed、错 model、
portable/Auto 对拍和内存合同，以及format 1.2八文件发布/重开/查询、External八文件计划、
精确FP32结果、overlay更新/删除/插入、gap配置兼容/上界及跨gap读取不评分跳过页。

冻结的跨架构 artifact BLAKE3 如下；任何格式变化必须升级 provider format并保留旧 reader：

| bits | model | 5-vector page |
|---:|---|---|
| 4 | `c2df3f42bcc4ef16b792ff0565f56c56fadb1733acb022e229582d53118f9044` | `b01faa16d4899520ea61014bc028e096b32d31282d076b00f02ee9e592a61fc7` |
| 7 | `ba0419cbc430ace22072880af7a8db9f0022682f890f14a1dd8485faffa84f9d` | `4e52d07ae1831bd94436a2f3785445811fa28351c28a395c4bc19c3a6218eae4` |

## 10万条持久盘三臂结果

[原始JSON](performance-reports/2026-09-27-paged-vector-quantization-100k-x86-64-persistent-ext4.json)
绑定提交`f39a6d1`，使用release、100,000×64 Cosine确定性聚类语料、64个质量query、每臂30个
轮转性能样本、top-25、8倍候选、16 KiB authority页和32 KiB最大gap。报告发布前源码干净
（仅排除用户`.gitignore`），全部公开分数与重算FP32 authority逐bit相同，查询内存归零。

合成fixture的4/7-bit Recall@25与NDCG@25均为1.000；这只关闭确定性回归门禁，不是领域金标。
相对28.919 MB精确artifact，4/7-bit总artifact为36.091/38.491 MB（增加24.80%/33.10%）；码数据
相对FP32 data为24.61%/32.93%，证明不能把理论位宽写成总存储压缩。

每查询range source bytes由精确28.848 MB降至4-bit 10.538 MB、7-bit 12.930 MB，分别减少
63.47%/55.18%；其中FP32 authority读取约3.298/3.289 MB，减少88.57%/88.60%。但资源ID顺序
使约199个候选落在约199个页，仍需约196.7个extent；32 KiB gap合并每查询只跨过约19.2/17.5
KiB，没有实质解决离散读取。warm P50/P95/P99从精确25.896/30.729/45.775 ms回退到4-bit
115.140/137.967/204.071 ms与7-bit 185.389/224.745/229.094 ms，P95分别为4.49×/7.31×。
该负结果明确拒绝当前配置的默认激活。

路径位于持久ext4而非tmpfs，但leaf是共享`Virtual Disk`、cache未受控、计时区间physical read为0；
报告状态为`persistent-smoke`，物理HDD认证因介质、cache、独占性、物理读取和延迟门禁被拒绝。
查询内存峰值为精确0.622 MB、量化3.166 MB并全部释放。下一步的语义局部性物理布局、coarse
partition和point locator已在[ADR-0298](adr/0298-partitioned-locality-vector-cold-layout.md)冻结设计；
尚未实现，不能靠继续放大gap掩盖随机寻道。

## 尚未关闭

- 领域金标 Recall@K/oversampling 激活阈值、语义局部性authority布局、百万级峰值 RSS、物理 HDD cold/warm/mixed I/O
  放大和前台/重建干扰。
- 原生 ARM64 model/page golden、NEON bit-exact、完整 E2E 与性能；cross compile 只能证明依赖图。

在这些门禁完成前，路径保持显式配置，不作为分页冷层默认；未提交物理介质报告前不得标注性能收益。
