# ADR-0094：分页全文codec性能门禁细节设计

- 状态：x86-64持久虚拟盘30样本完成；两候选默认启用均被拒绝，物理HDD/ARM64开放
- 日期：2026-09-12
- 关联：ADR-0048、ADR-0066、ADR-0067、ADR-0078、ADR-0079、ADR-0092

## 目标

为分页全文三文件的Raw、adaptive LZ4-fast和adaptive Zstandard level 1建立同语义、可重复的构建/open/query对照。该门禁只裁决现有版本化codec与统一CRC内核，不新增Provider分支、自有SIMD或异步I/O后端。

## 工作负载与交替顺序

同一ignored production-profile入口使用流式确定性source，默认100,000文档、每case 30样本。包含两种等规模分布：

- `repetitive`：公共term、固定phrase、低基数分片term及重复片段，代表高可压缩posting/document页；
- `diverse`：保留相同公共term与phrase查询oracle，同时加入由ordinal生成的固定宽度多样term，降低数据页重复度。

每个样本轮次旋转三种codec执行顺序，两个分布也按轮次交替起点，避免固定“先Raw后candidate”把温度和后台抖动系统性归给某个codec。每次构建使用同一持久root下的新namespace、新Provider、独立Runtime、独立Store和设备Governor；不得复用上一制品或累计Provider指标。

## 正确性与资源合同

- 三codec对同一分布的Any/All/Phrase/missing结果ID、顺序和score bits摘要完全一致；每样本都执行verify。
- source shape、External plan、receipt、workspace账本、三final、零scratch残留、Runtime/query/capacity used归零全部断言。
- 报告记录每样本build/open/query、artifact bytes、scratch读写、workspace实际并发峰值、计划workspace上界、Provider目录/data/CRC/codec工作量及process I/O。
- production证据要求恰有两种分布、三codec、每case至少30样本且文档数不少于100,000；更小参数只能标记`smoke-only`。
- root和report沿用ADR-0092持久路径规则，拒绝`/tmp`、`/dev/shm`、tmpfs、ramfs和已存在报告；源码非clean-tree只能输出诊断，不能发布为认证。

## 性能裁决

以同轮Raw为基线，分别输出build/open/query配对相对变化的95%区间、artifact byte ratio和workspace ratio。虚拟持久ext4结果只能裁决CPU回归、格式大小和账本，不裁决物理HDD冷读。

候选codec进入默认策略至少还需在x86-64与ARM64的指定同型号物理HDD各自满足：查询P95不回退超过5%、构建P95不回退超过10%，且artifact或实际设备读取平均下降至少20%；结果一致与错误矩阵必须先通过。若process physical read接近零，不得把warm query差异归因于HDD。

只有profile证明CRC、varint或posting交集是端到端显著热点，才设计portable authority加x86-64/ARM64可替换SIMD kernel，并要求逐字节、score bits、损坏边界相同。只有浅队列对照证明同步positioned I/O受队列等待主导且收益至少10%，才单独评估`io_uring`；本门禁不授权Direct I/O。

## 实施顺序

1. 扩展现有分页全文性能入口，复用相同source、配置、oracle、路径拒绝和报告工具。
2. 先用10k×1 smoke验证六case、顺序旋转、摘要与账本。
3. clean-tree提交后在`/dev-data`执行100k×30并归档原始JSON；若介质仍是Virtual Disk，只关闭持久虚拟盘回归。
4. 在指定物理HDD与原生ARM64重复相同矩阵，再决定默认codec及是否需要硬件专用优化。

## 实施记录

- 2026-09-12：实现同一分页全文performance target内的独立codec门禁。六case按样本轮换codec顺序并交替分布起点；每次使用新Provider、Runtime、Store、device governor和持久namespace。报告包含原始样本、配对95%区间、artifact/workspace ratio、完整plan/receipt/workspace、Provider页/CRC指标和process I/O。
- `/dev/sdd1`持久ext4上的10k×1 smoke通过：两种分布内三codec的Any/All/Phrase/missing候选与score bits摘要完全相同，压缩页被真实读取并校验，所有scratch删除且Runtime/query/capacity used归零。该运行源码非clean-tree、每case仅1样本且physical read为零，只验证harness，不归档为性能证据。
- clean-tree提交`5cd5242`的[100k×30原始报告](../performance-reports/2026-09-12-paged-fulltext-codec-100k.json)完成180次独立构建。两种分布内三codec的结果摘要完全相同，CRC与资源账本均通过；process storage read合计仅0～28 KiB，因此open/query仍是cache路径，不是物理HDD证据。
- 重复分布中LZ4/Zstandard制品分别为Raw的71.32%/67.70%，build配对均值变化为-4.39%/-0.63%；但query分别回退18.14%/11.81%，95%区间为`[+6.09%, +33.53%]`/`[+0.13%, +28.07%]`，超过5%门槛。
- 多样分布中LZ4/Zstandard制品只减少16.77%/19.02%，均未达到20%；Zstandard build均值回退11.15%，95%区间`[+4.56%, +21.01%]`，也超过10%门槛。虽然两候选open均因文件更小而改善，且多样分布query约改善7%，仍不能抵消全分布硬门槛失败。Raw默认保持不变。
