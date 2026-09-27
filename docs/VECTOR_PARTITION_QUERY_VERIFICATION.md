# 分区向量查询验证

## 当前结论

format 1.3仍保持硬关闭。本里程碑完成了查询路径第一个独立生产前置件：按Partition Directory物理range执行的
受预算、页内存有界、顺序读取器；最终六文件生命周期也已实现并纳入发布后证明。完整查询协调器、
overlay/Engine生命周期及非功能证据仍未完成，因此不能宣称format 1.3可发布。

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

## 资源语义

一次range scan读取的总字节恰好等于directory声明的`data_bytes`：每页固定前缀和余量分别读取，不重复读取
prefix。内存上界复用冻结data plan的保守peak，它覆盖最大页、decoded records、codec workspace和allocator slack。
range即使大于内存也逐页推进。

## 未完成硬门禁

- partition model probe、directory批量命中、fixed-width量化评分、候选TopK；
- Point Route批量定位、唯一FP32页精排和overlay合并；
- Engine build/open、备份恢复、故障注入与完整E2E；
- 领域Recall、百万级RSS、持久硬盘吞吐/尾延迟、x86-64与ARM64原生互换。

上述项目全部通过前，Provider继续拒绝format 1.3 descriptor。
