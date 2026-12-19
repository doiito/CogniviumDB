# ADR-0095：External输出形状证明与分页全文容量收紧

- 状态：Accepted；合同与1m证据有效，输出shape精度由ADR-0097扩展
- 日期：2026-09-13
- 关联：ADR-0074、ADR-0083、ADR-0090、ADR-0092、ADR-0093

## 问题

分页全文External计划目前只知道source拥有内存字节数，使用`16 * input + 1024 * records`估计Analyzer展开量。100k×30持久盘结果显示workspace计划比实际峰值高28～42倍。直接按样本比例缩小不构成任意合法输入的上界，也会破坏容量不足时在创建staging和消费构建source之前拒绝的合同。

Engine已经为每次External generation执行一次不保留delta的权威状态形状扫描。该扫描可以同时运行常量空间、Provider版本绑定的输出profiler；不应在Runtime容量准入之后增加一次source预读。

## 接口与信任边界

通用Index SPI增加可选`ExternalBuildProfiler`和不可变`ExternalBuildProjection`。Projection绑定Provider、规范化配置摘要、source snapshot/count/bytes，并声明：

- 主run最大记录数、总编码payload和单记录编码上界；
- 单个source delta展开后的最大瞬时chunk charge，用于在准入前证明一批可装入run pool；
- 辅助run最大记录数、总编码payload和单记录编码上界；
- Provider私有、版本化的source投影摘要。

`IndexDeltaSource`可携带一个Projection；不携带时所有Provider保持原保守计划。Runtime只把绑定和基本算术均有效的Projection交给Provider计划器。调用方不能直接选择较小的计划：Provider根据Projection重算，builder在读source前再次用同一纯函数重算计划。

分页全文profiler使用Analyzer新增的`analyze_output_shape`合同。ADR-0095初版只扫描UTF-8文本且不构造token或集合，返回精确token数、token UTF-8总字节数和最大term字节数，并用`distinct_terms <= tokens`推导上界。ADR-0097保留这些合同，同时以受父池治理的每文档有界exact set增加distinct term计数/字节上界；超过固定上限仍安全回退本段token上界。两版均执行与正式Analyzer相同的输入、term、token与position限制，每个position varint最多5字节。

实际构建继续执行正式Analyzer；spill阶段累计真实展开记录和编码字节，并重算Provider投影摘要。完成source消费后必须同时满足摘要相等、source计数/字节相等、实际主run形状不超过Projection。任何差异均失败关闭，不产生可见generation。辅助目录形状来自主run上界的数学推导，并继续由workspace emitter硬帽二次约束。

## 生命周期容量公式

令`S`为所有初始主run的最大总字节，`M`为单个合并主run上界，`D`为目录run集合上界，`FD`与`FI`分别为data与directory最终文件上界。run上界包含每记录最坏一页header以及每个文件的header/footer。

```text
scratch_peak = max(2*S, M + 2*D)
final_max    = FD + FI + metadata_envelope
workspace_peak = max(
  scratch_peak,
  M + D + FD,
  D + FD + FI,
  final_max
)
```

`2*S`覆盖某轮仍持有输入run且正在顺序写输出run的最坏时点；`M + 2*D`覆盖保留主run时目录spill/merge。`FD`和`FI`先使用逐格式可证明的编码上界，不用观测平均值。所有乘加均checked，并受现有1 TiB policy硬帽、run数量、merge pass、entry数量与Store设备共享容量门禁约束。

## 模块化与兼容性

- Analyzer输出形状、External profiler与Projection属于`index-api`扩展点；Provider可以独立实现新的算法，不要求Engine理解索引格式。
- 分页全文的profile、run集合上界和生命周期计划分别位于独立模块，producer只做复核与编排。
- 无profiler、非权威source和其他Provider继续使用旧接口与保守计划；该优化不是正确性前提。
- 正式源文件保持少于3,000行；x86-64与ARM64执行完全相同的checked算术、摘要、字节格式和错误矩阵。

## 测试与性能门禁

先覆盖Analyzer shape与正式token输出等价、Projection绑定/篡改/溢出、无profile回退、容量拒绝零source读取、构建期摘要或上界不一致、偏斜/长term/中英文/删除/Noop/空source。随后执行workspace测试、strict Clippy、production build、架构与正式文档门禁。

规模证据只写入`${PERSISTENT_DIR}`持久文件系统。重跑1m Raw时必须证明结果摘要、三文件verify/CRC、receipt、零scratch和资源归零不变，同时报告新旧workspace上界与实际峰值。该介质若仍为虚拟盘，只能关闭容量精度与持久盘回归；物理HDD cold/warm 30样本和原生ARM64仍是独立硬门禁。

本设计不改变Raw默认codec，不新增自有SIMD、Direct I/O或`io_uring`路径。CRC继续使用已验证的x86-64/ARM64运行时内核；只有profile证明端到端热点和两架构结果一致后才增加其他硬件路径。

## 不采用

- 不在容量准入之后预读source或以实际输出补做准入。
- 不信任调用方提供的任意字节预算，也不允许Projection跳过builder复核。
- 不以当前语料的平均压缩率、workspace倍率或操作系统页缓存命中率作为硬上界。
- 不为容量估算构造完整token向量、term集合或排序缓冲。

## 实施记录

- 2026-09-13：完成通用SPI、Unicode O(1)输出shape、Engine权威扫描接入、Runtime绑定校验、Local Store wrapper透传、分页全文profile/计划/构建复核和performance harness。测试覆盖错误Provider绑定在source读取前拒绝，以及同shape文本被替换后摘要不一致、零可见generation和staging清理。
- `${PERSISTENT_DIR}`持久ext4的10k production smoke完成重复/多样文本×Raw/LZ4/Zstandard六case。Raw计划/实际workspace分别为81,205,320/12,172,317 B和94,805,320/19,257,776 B；所有codec的查询摘要、CRC、scratch/final账本和资源归零通过。源码为dirty tree且介质为Virtual Disk，此结果只验证上界与harness。
- clean-tree提交`9596aba`的1m Raw复测保持旧基线589,731,098 B三文件、run-chain、查询摘要、83 runs/3 passes逐项相同。workspace计划由50,055,539,840降至7,497,471,360 B（-85.02%），覆盖1,216,409,737 B实际峰值6.16倍；容量预留和所有内存池结束归零。构建36.750 s、process physical read为0，故只关闭容量精度，不宣称物理HDD延迟收益。
- 偏斜输入的profile生命周期上界可能高于旧输入膨胀式估算。旧估算不是Analyzer任意输出的证明，不能仅因workspace更小而替代绑定Projection：否则其`maximum_runs`等逐阶段硬帽可能低于真实展开量。存在有效Projection时必须使用profile计划；无Projection时才兼容旧估算。builder在消费source之前调用同一profile函数复核，并在构建后校验Projection摘要与实际输出上界。
