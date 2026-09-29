# ADR 0329：受治理的 Artifact Run 顺序读取缓冲

- 状态：Implemented
- 日期：2026-09-28
- 依赖：ADR-0301、ADR-0305、ADR-0326～0328

## 背景

format 1.3在干净提交`9fcfb01`上的正式1,000,000×64 production门禁已通过，但原始报告显示External build的
workspace执行48,056,587次scratch read调用并读取15,134,540,756字节。最终六文件只有412,120,644字节，
调用放大的主要来源不是最终格式，而是artifact-backed raw sort run：通用run reader对每条记录分别读取8字节前缀和
剩余record，完整验证后迭代又重复同样的小读取。locality sort、Point Route sort和typed final cursor复用该路径，
因此一百万条记录在多轮merge与多次重放中放大为数千万次positioned read。

报告的build wall为134.313秒，CPU执行约131.222秒，说明当前虚拟持久盘主要受CPU和小调用治理开销影响；在物理HDD上，
同样的调用形状还会增加系统调用、队列和潜在寻道成本。通过该规模门禁只能证明容量与RSS正确，不能接受这种I/O形状作为
生产性能终点。

## 决策

增加可复用的`ArtifactBufferedCursor`，在不改变任何持久格式的前提下把顺序小读取合并为有界range read：

1. cursor只依赖`Arc<dyn ArtifactByteSource>`，实现标准`Read + Seek`。构造时以fallible allocation一次取得固定缓冲；
   `Seek`在`0..=len`之外失败，缓冲内seek不产生后端I/O，缓冲外下一次读取重新填充。
2. 小读取从缓冲满足；大于等于缓冲容量的调用直接读入调用方buffer，避免一次额外复制。填充长度以实际source剩余长度
   截断，不越过EOF，不把短读静默解释为成功。
3. sort run的缓冲容量固定为`min(policy.io_buffer_bytes, maximum_decoded_block_bytes)`。非空run下该值非零；每个fan-in
   reader占用一个缓冲，替代`SortPlan.maximum_operation_memory_bytes`中已经按`fan_in + 4`预留的decoded-block slot，
   不新增未记账内存。单reader验证与typed replay同样落在剩余slot内。
4. artifact-workspace merge、spill后完整验证、locality typed cursor和Point Route typed cursor必须使用同一helper创建
   缓冲reader，禁止各模块自定未治理buffer大小。
5. cursor不缓存跨调用可变数据、不改变source usage语义，不绕过Device I/O governor、CRC、BLAKE3、deadline或失败注入。
   scratch内部读取策略变化不升级format 1.3，也不改变External Sort raw-run wire。
6. 不在此阶段引入`io_uring`、Direct I/O或异步预取。先通过可移植顺序合并消除确定的小调用放大；只有物理介质A/B证明
   仍受提交/队列瓶颈限制，才设计独立可取消异步后端。

## 验收门禁

- common cursor覆盖顺序小读、缓冲内/外seek、EOF、越界、直接大读、后端错误和使用计数；
- multi-run/multi-pass locality与Point Route结果、run摘要及最终六文件digest逐字节不变；
- 既有error/panic/process-exit矩阵、变异门禁、strict Clippy和双目标编译继续通过；
- 在相同1,000,000×64 production形状上，scratch read calls相对`9fcfb01`基线至少减少90%，read errors保持0，
  Runtime/query/capacity结束归零，RSS仍不超过1 GiB；
- build wall不得回退超过10%。共享虚拟盘上的改善只授权该代码路径，不替代物理HDD cold/warm/mixed认证。

## 实现

提交`492148b736d330c1608bfae3bc68acd8a77f944c`完成以下实现：

- index API提供fallible固定容量`ArtifactBufferedCursor`，覆盖小读合并、缓冲内外seek、EOF、越界、直接大读与
  backend error不前移；
- paged-vector私有`open_buffered_sort_run`先重验`SortPlan`，并唯一计算
  `min(policy.io_buffer_bytes, maximum_decoded_block_bytes)`；
- artifact merge、spill后run验证、locality typed replay与Point Route typed replay全部接入该helper；
- 缓冲占用现有`maximum_operation_memory_bytes`已经为每个merge source预留的decoded-block slot，计划值与运行时峰值
  均未增加，持久格式及最终字节不变。

单元与组合验证覆盖公共cursor、multi-run/multi-pass typed sort、142项paged-vector测试、4项真实故障矩阵、
2,034-case变异门禁、workspace strict Clippy、架构及正式文档门禁。受影响的`index-api`与`index-vector-paged`
全部targets/features另以GCC 10.3 sysroot通过`aarch64-unknown-linux-gnu`交叉编译；该结果证明可移植编译，
不替代原生ARM64运行和NEON性能证据。

## 百万规模 A/B 结果

候选报告为
[2026-09-28-format-1-3-scale-1m-buffered-x86-64-persistent-ext4.json](../performance-reports/2026-09-28-format-1-3-scale-1m-buffered-x86-64-persistent-ext4.json)，
SHA-256 `5ea70eb401069391c53fd0acd1e2b962e57562e3bc964be90f07d0671d86f698`，绑定上述干净实现提交。
它与`9fcfb01`基线使用相同的1,000,000×64、256 partitions、57 spill runs、2 merge passes、production profile和
持久ext4根：

- scratch read calls由48,056,587降至87,628，减少99.8177%，read errors保持0；
- scratch logical read bytes由15,134,540,756增至15,209,808,420 B（+0.4973%），是受限顺序预读带来的允许开销；
- build wall由134.313秒降至105.249秒，改善21.639%；没有触发“回退不超过10%”门槛；
- 六个最终文件的长度与BLAKE3逐项不变，总计412,120,644 B；查询结果摘要亦保持
  `758008216ec9e41aec5e787ae382ff660621c8cc8eb9f34407451b3ac99f8dc2`；
- Runtime逻辑峰值仍为1,313,391,872 B，workspace峰值仍为1,509,641,027 B，query memory峰值仍为
  10,039,180 B；build RSS/HWM增长由35,475,456降至35,405,824 B，所有结束态资源归零；
- reopen由59.728降至55.445秒，查询P50/P95/P99为91.196/133.649/141.782毫秒。它们是单次共享主机观测，
  仅作诊断，不作为稳定延迟改善声明。

因此本ADR的软件调用放大与内存/正确性门禁已关闭。报告仍因`Virtual Disk`、非独占主机和未控制cache明确拒绝
物理HDD认证。

## 结果边界

该优化针对内部scratch顺序访问，不减少FullArtifact首次打开的强校验工作，也不改变查询的`nprobe`、候选数或Recall。
若首次打开59.728秒仍不满足运维目标，应另行设计带可信增量证明的启动策略，不能通过跳过完整性证明来换取启动速度。
