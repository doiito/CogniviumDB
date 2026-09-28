# 分区六文件FullArtifact验证记录

状态：发布后六文件身份、双模型重开、模型assignment、directory↔双data及Point Route↔FP32双向证明 complete；查询与非功能门禁未完成

## 已交付

- `PartitionedFullScrubPlan`在payload I/O前绑定完整Manifest seed、generation plan、hash buffer、route batch、模型
  resident上限、data精确读取字节及总体峰值；篡改计划不能执行。
- snapshot必须恰好包含partition model、quantization model、FP32 data、quantized data、Point Route和Partition
  Directory。通用range scrub重算Manifest与六个完整文件BLAKE3，不接受额外文件。
- 两个模型文件受预算重读后分别经不可替换registry取得provider，逐项复核identity、capabilities、spec、inspect
  shape、声明/实际resident memory及`verify()`；quantization model还必须提供与data宽度/摘要一致的fixed-width
  code port。
- Directory structural scrub的有序visitor与两份data range cursor锁步，逐字段比较双range；FP32同次顺扫逐record
  重算partition assignment和16-byte locality key。两份data分别完成header/page/CRC/codec/顺序/layout摘要证明。
- Point Route structural scrub后，有限batch按FP32 page offset归组；每个locator精确复核page bytes、header CRC、
  partition、record ordinal与tenant/resource。唯一route key、逐条命中及route/data等计数共同证明双向覆盖。
- receipt只有全部阶段成功才设置`full_artifact=true`，并报告六文件hash、双模型、双data、目录/route结构、assignment、
  route反查页数/字节和总checked bytes。

## 测试证据

真实portable centroid模型的96条、多tenant、多partition发布后E2E通过；route batch为17，完整重开后96个assignment
与96个route逐条成立。规范空generation也获得完整FullArtifact receipt。错误Manifest seed在零I/O预算下先于payload
读取失败，quantization model与data精确I/O预算各少1、真实模型assignment candidate少1均返回`BUDGET_EXCEEDED`且无部分成功。既有node/page逐字节损坏、CRC、digest、预算及
deadline矩阵继续覆盖底层组成件。

六文件组合golden为：

```text
8d65cbdabd651e956b5111e5c6f100907b5acc9b733d0470dae031178f33070c
```

当前paged-vector库完整测试为196项通过、2项库内介质测试显式忽略；另有3项持久介质性能测试仅在提供持久介质
根时运行。strict Clippy、ARM64纯Rust交叉检查、架构/正式文档及单文件3000行门禁在提交前复核。

ADR-0318新增不依赖`PartitionedGenerationPlan`的自描述FullArtifact入口：partition model从envelope重开，量化模型由
规范provider/spec重开，双data、directory和Point Route全部从自身header重建。组合证明交叉绑定双模型摘要、metric、
dimension、partition count、code width、双文件长度、layout和全量记录；其报告与构建期plan路径一致。独立内存计划按
阶段取峰值，量化模型在data验证前释放、partition model在assignment后释放。

## 保持开放的硬门禁

FullArtifact完成不等于format 1.3可发布。Point Route与locality物理顺序不同，有限batch不能保证全局顺序I/O；
物理HDD必须单独测量随机读放大、cold/warm尾延迟和batch消融。partition probe/range query与Engine
生命周期、百万级RSS、fuzz、原生x86-64/ARM64互产互读仍未关闭。
