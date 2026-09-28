# 分区向量查询验证

## 当前结论

format 1.3的Provider external writer已经接入，通用buffered writer仍失败关闭，default切换保持硬关闭。六文件不可变base查询与overlay合并内核已经完成：按Partition Directory物理range执行
受预算、页内存有界的量化扫描，再经Point Route定位唯一FP32 authority精排；tenant overlay在独立模块中执行
确定性遮蔽和精确评分。Provider/Engine range-open现已在发布对象前执行FullArtifact scrub并接入KNN/rerank/overlay；
external producer和完整数据库backup/restore已通过真实持久Store E2E；非功能证据仍未完成，因此不能宣称format 1.3可发布。

## 已验证能力

- 打开时复核数据文件长度、规范header、冻结identity与summary；
- payload I/O前完整预检range bytes，并一次扣除精确record candidate预算；
- 每页只保留固定前缀、当前page及codec解码状态，不按partition总大小分配；
- range内offset、stored first-record ordinal、tenant与partition连续；
- 每页wire、三类CRC、codec、解压倍率、tuple顺序继续复用通用decoder；
- directory首page CRC、page count、record count和range bytes全部闭合；
- I/O或candidate预算少1均在零payload读取时失败；首CRC错配不返回成功receipt；
- 压缩多页真实writer输出可被范围读取器完整读回。
- quantization model作为第六final由同一workspace写入、重开并完整BLAKE3 readback；
- 发布后scrub从不可替换registry复核provider identity/capabilities/spec/shape、声明与实际resident memory、
  `verify()`及fixed-width code shape，并与量化data/directory的model digest和record width闭合；
- 空/非空六文件E2E、六文件golden和新增workspace故障点的error/panic/process-exit重试矩阵通过。
- partition model严格返回固定`nprobe`个有限、距离有序且ordinal唯一的probe；结果按数值ordinal排序后执行一次
  tenant-bound Partition Directory批量定位，miss不回退到其他tenant；
- 命中的quantized range按物理offset排序，fixed-width provider只解释opaque code。range reader从主请求预算
  一次预留record work，provider使用同deadline的prepaid子预算逐码计费，避免双重收费；
- approximate TopK只保存受配置限制的候选，分数不公开；候选Resource ID严格唯一后由Point Route批量定位；
- 精排先计算唯一FP32页总字节并完整预检，再按offset分组读取。每个locator复核page bytes/header CRC、partition、
  page ordinal、tenant与resource ID，公开结果只使用FP32精确距离；
- 真实96条、多tenant、多partition、RaBitQ 4-bit六文件发布快照查询，`nprobe=8`覆盖全部partition、32个tenant候选，
  top-10 ID与分数逐bit等于全量FP32 oracle；不存在tenant返回空且零range扫描。
- overlay在base I/O前一次扣除完整FP32评分工作；重复ID失败关闭，delete遮蔽base，update/insert使用相同metric精确
  评分。base精排深度扩为`k + overlay_count`，候选容量不足时明确拒绝而不返回不完整Top-K；三类mutation合并结果
  逐bit等于应用overlay后的全量FP32 oracle。
- FP32、quantized data、Partition Directory和Point Route全部从自身header重建运行态；组合根交叉验证双模型摘要、
  representation、dimension、partition count、code width、双data长度与locality layout。真实六文件查询E2E不再传递
  data/directory/route构建plan。

## 资源语义

一次range scan读取的总字节恰好等于directory声明的`data_bytes`：每页固定前缀和余量分别读取，不重复读取
prefix。内存上界复用冻结data plan的保守peak，它覆盖最大页、decoded records、codec workspace和allocator slack。
range即使大于内存也逐页推进。

## 未完成硬门禁

- 物理介质故障、长稳与发布级非功能E2E；软件组合故障矩阵已由ADR-0324关闭；
- 领域Recall、百万级RSS、持久硬盘吞吐/尾延迟、x86-64与ARM64原生互换。

上述项目全部通过前，Provider只允许通过受治理external build生产1.3代际，不开放buffered build，也不将其设为
preferred format。
