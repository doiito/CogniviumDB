# ADR 0340：分段量化到热层整库量化的通用适配器

- 状态：Accepted；软件实现完成，生产非功能认证保持Partial
- 日期：2026-09-30
- 关联：ADR-0278、ADR-0290、ADR-0296、ADR-0309、ADR-0339

## 背景

ADR-0339已把PQ8、Block-OPQ8和Binary实现为`SegmentedVectorQuantizer`，并接入format 1.3冷层六文件路径。
原方案16.7还要求HDD部署把热HNSW与量化码保留在内存；当前热层`QuantizedLayeredGraph`只接受整库
`VectorQuantizer`，因此尚不能复用这三个算法。

为每种算法再实现一套整库训练、wire和估计会形成两个语义权威；让图模块按provider ID解析分段模型或码又会破坏
可扩展索引边界。需要一个算法无关适配器，把现有共享模型和固定宽码组合为`VectorQuantizer` artifact，同时保持
原分段provider是唯一算法实现。

## 决策

### 模块和身份

新增独立safe Rust crate `vector-quantizer-adapter`。它只依赖通用index API，并接受：

- 一个不可变`Arc<dyn SegmentedVectorQuantizer>`；
- 一个与分段provider不同的整库`VectorQuantizerIdentity`；
- 固定外层format 1.0。

首批显式身份为：

| 分段provider | 整库provider | 热图algorithm |
|---|---|---|
| `builtin.vector.segmented-pq8-d12` | `builtin.vector.pq8-d12` | `builtin.vector.graph-pq8-d12` |
| `builtin.vector.segmented-opq8-d12-b48` | `builtin.vector.opq8-d12-b48` | `builtin.vector.graph-opq8-d12-b48` |
| `builtin.vector.segmented-binary` | `builtin.vector.binary` | `builtin.vector.graph-binary` |

默认ANN算法不改变。上述图必须由用户显式配置，并继续受`index-ann`的FP32 authority精排和Recall激活门禁保护。

### Artifact

适配器使用唯一256字节小端header，body为：

```text
header | segmented_model_artifact | fixed_width_codes
```

header绑定外层/分段provider identity digest、spec digest、metric、曲率、dimension、padded dimension、seed、
vector count、code width、model/code offset与长度、model digest、body digest、header CRC和全零reserved。长度算术全部
checked；截断、尾随、unknown version、身份/spec漂移、非规范reserved、CRC/BLAKE3错误均失败关闭。

适配器不嵌套分段page envelope，避免每种算法的page header成为热层整库格式的一部分。模型仍由原provider解析，
每条码仍由`FixedWidthVectorCodeModel`编码和验证。为此固定宽码SPI增加独立`validate_code`端口；默认实现失败关闭，
只有能完整验证私有码的provider才能进入通用适配器。PQ的任意u8中心ordinal合法；Binary必须复核有限非负scale、
尾bit与zero-scale规范性。

### Prepared query

现有整库`PreparedQuantizedQuery`只持字节，而分段SPI使用类型安全的进程内opaque state。公共类型增加可选typed state
构造和downcast读取，同时保留既有byte构造及`state()`行为。typed state不进入持久格式、不序列化、不跨进程；
适配器外层query绑定整库provider identity，内部保存由已打开分段模型产生的`PreparedSegmentedQuantizedQuery`。
逐候选估计只做一次downcast和原固定宽码调用，不为每个候选重新准备query或分配内存。

### 生命周期和内存合同

`build`按以下固定顺序执行：验证shape→训练分段模型→复核实际模型不超过训练retained合同→取得open/encode合同→
打开模型→一次分配最终外层artifact→逐向量直接写入最终code section→封装摘要→重新inspect。输入切片通过只读可重放
source访问，不复制全部向量。

预构建内存上界使用分段训练的`peak/retained`、固定码宽和最终container上界，并从模型retained与dimension派生
独立decoded-working envelope。适配器要求实际model-open与encode峰值不超过训练peak和该envelope的较大值；若
provider违反该通用可适配前提，在分配或编码前以稳定合同错误拒绝，而不是低报内存。预构建retained按打开后的
外层artifact副本、decoded model envelope和owner overhead计费；`open_memory`再以实际artifact和模型合同收紧。
query内存完全复用分段模型合同。

### 打开、验证和热图组合

`inspect`只做外层shape、完整性和嵌套模型inspect，不分配与不扫描码。`open`先完成全部外层校验，再按分段provider
打开模型，复核model digest、padded dimension和code width，随后逐码执行`validate_code`；全部成功后才发布
`QuantizedVectorSet`。`estimate`检查外层prepared identity/index范围并把内部typed query交给固定宽码端口。

Engine把三个整库adapter注册进`VectorQuantizerRegistry`，再用既有`QuantizedLayeredGraph`注册三个图身份。
`index-ann`、图codec、Recall gate和FP32 rerank无需算法分支或格式修改。

## 模块拆分

- `format`：外层container的唯一encode/inspect实现；
- `source`：借用切片的可重放source；
- `adapter`：`VectorQuantizer`构建/打开和资源合同；
- `set`：typed query、固定码估计、verify和resident计费；
- `tests`：通用fixture、真实PQ/OPQ/Binary、损坏、资源、query和图集成测试。

生产文件继续尽量低于3000行。适配器不得依赖Engine、ANN或任何具体产品量化crate；产品组合根负责注入provider。

## 验收

- 三种整库provider的build/inspect/open/prepare/estimate/verify与分段model+fixed-code逐bit一致；
- golden覆盖外层header/body，逐字段/逐section损坏、截断、尾随、错provider/spec/model、非法Binary码全部失败关闭；
- build/open/resident/query合同及预算少1通过，空库与最大checked shape不出现不受限分配；
- 三个热图artifact构建、重开、候选搜索和向量摘要通过，graph artifact不重复保存FP32；
- Engine ANN对三个显式algorithm完成build、Recall激活、查询、FP32精排、重启和备份恢复；
- strict Clippy、全测试、x86-64/ARM64交叉编译和文件行数门禁通过；原生双架构、领域质量和物理HDD仍独立开放。

## 不采用

- 不复制PQ/OPQ/Binary算法、模型或码格式；
- 不在热图或Engine中按provider字符串解析私有artifact；
- 不把typed prepared state序列化或暴露为网络协议；
- 不把热层artifact的候选码比例称为完整ANN内存比例；图拓扑、目录和FP32精排表必须分别计量；
- 不因适配完成而切换默认ANN算法或绕过Recall激活门禁。

## 实现快照

提交`05bfaaee0e650a2809d809072bff3c31de7c5145`已交付独立适配器crate、typed prepared state、固定宽码
语义验证端口、PQ/OPQ/Binary三个整库provider、三个热图algorithm及Engine构建/激活/查询/重启/备份恢复E2E。
全工作区all-targets/all-features测试、strict Clippy、架构与正式文档门禁通过，ARM64交叉检查通过。原生双架构、
领域质量、独立热图CPU/RSS分布和物理介质矩阵仍开放；完整证据与边界见
[热层向量量化通用适配器验证](../HOT_VECTOR_QUANTIZER_ADAPTER_VERIFICATION.md)。
