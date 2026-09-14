# ADR-0169：Manifest 类型化投影能力绑定

- 状态：Implemented（Manifest v6、逐文件证明、兼容回退与混合 generation 门禁已实现；最终 MVCC typed query 待完成）
- 日期：2026-09-14
- 前置：ADR-0028、0042、0075、0165、0166、0167、0168

## 问题

类型化列及其统计是从权威 payload 派生的可选加速制品。文件强摘要可以证明字节未变化，却不能证明当前运行时注册的 projector、schema generation 和字段契约与写入这些字节时完全相同。若查询仅按文件中相同的 schema ID/version 启用裁剪，重启后注册表变化可能把旧制品误当作当前能力；统计否定一旦错误，会产生不可接受的漏查。

反过来，旧 Manifest、旧文件、未注册 schema 或注册表升级不应使权威数据不可读。派生制品不具备权威性；缺少证明时必须禁用加速并回退权威扫描，而不是把兼容升级变成数据库不可用。

## 决策

### Manifest v6 与逐文件绑定

新增 Manifest 格式版本 6。每个 `FileBinding` 增加可选 `typed_projection`：

```text
typed_projection {
  contract_version: 1
  registry_digest: BLAKE3-256
}
```

`registry_digest` 使用类型化投影注册表既有 canonical digest，覆盖有序 projector identity、schema identity 及完整 schema digest。相同配置在 x86-64 与 ARM64 上必须得到相同字节和摘要。`contract_version` 使未来摘要输入或证明语义可升级；未知版本不能启用加速。

文件已有的 `bytes + CRC32C + BLAKE3` 绑定整个不可变文件，因而已经覆盖 typed value/statistics 的确切字节。Manifest 不重复保存第二份制品摘要，避免两份相同含义的证明产生分歧。

### 发布规则

- 所有新 Manifest 发布使用 v6，并携带完整范围水位分区；v4 的 uniform 水位和 v5 的分区水位继续只读兼容。
- 使用非空 typed projection registry 新编码的 Columnar Base 或 Delta Run 必须记录 v1 binding；空注册表或没有类型化投影能力时记录 `None`。
- binding 描述“该文件由哪一个完整 registry 契约编码”，即使某个文件因数据类型不匹配而没有实际 typed column，也保留相同 binding，使生成过程可审计且规则无数据依赖。
- checkpoint、range checkpoint、compaction 和 history augmentation 新生成的文件使用当前 binding；未重写的旧文件保留原 binding，禁止凭当前进程配置给旧字节补签。
- Manifest 的 BUILD、VERIFY、FSYNC、PUBLISH、RETIRE 顺序不变；备份与恢复原样保存 binding。

### 打开与查询资格

Manifest v4/v5 中没有该字段，其文件视为 unbound。v6 要求字段结构 canonical：contract version 只能是 1，digest 必须是有效 BLAKE3-256 表示；非 Columnar 权威文件不得宣称 typed binding。

数据库打开仍以权威列、文件强摘要和 CRC 为正确性条件。typed pack 是 optional column：运行时注册表为空、不匹配或 binding 缺失时，允许打开并读取权威数据，但该文件的类型化投影资格为 `Unavailable`。只有以下条件同时成立才为 `Eligible`：

1. 文件格式支持 typed optional column；
2. Manifest binding contract version 已知；
3. binding digest 与当前完整 registry digest constant-time 相等；
4. 目标 schema/field/predicate algorithm 当前可用；
5. 读取时 typed value/statistics 的内层 identity、generation、digest 和完整性再次通过验证。

资格证明只允许从 `Eligible` 进入统计剪枝；其他状态必须进入 authority fallback。不得把 mismatch 当成空结果，也不得只校验请求涉及的局部 schema 后忽略注册表其余变化。注册表变更后的新文件和旧文件可以在同一 view 中共存，每个 source 独立选路，最终结果仍经过统一 MVCC winner 和权威复核。

### 兼容与失败语义

- v1–v5 Manifest 保持可读；内存迁移不得伪造 binding。
- 旧 binary 遇到 v6 按 unsupported format fail closed，不能忽略新字段后运行。
- v6 中 binding 结构损坏、未知 contract 或不允许的文件格式属于 Manifest corruption；合法但与当前 registry 不匹配属于加速 unavailable，不阻止权威打开。
- typed 内层损坏在实际读取或完整 verify 时仍 fail closed；“回退”不是忽略已读到的损坏。

## 模块边界

- `storage-columnar/typed/registry.rs`：canonical registry digest、空注册表判断；不理解 Manifest。
- `storage-local/manifest/model.rs`：v6 wire model 和 typed binding value object。
- `storage-local/manifest/verify.rs`：格式、contract 与文件角色的结构校验。
- `storage-local/manifest/coverage.rs`：v4 uniform、v5/v6 partitioned coverage 兼容。
- `storage-local/read_view`：逐 source 资格判定；不实现 predicate 算法。
- checkpoint/run writers：只把当前 registry proof 传给新文件 binding，不决定查询结果。

上述模块继续遵守单文件不超过 3,000 行的硬门禁。

## HDD、压缩与硬件加速边界

binding 位于小型 Manifest，不增加数据页随机读取。资格在发起 typed statistics/value I/O 前判定，避免在 HDD 上先读无资格制品再回退。后续候选读取按同一文件 generation 和 offset 排序，连续范围在 deadline、浪费字节和内存预算内合并；跨文件 offset 不作物理顺序比较。

CRC32C 继续使用共通运行时硬件分派：x86-64 可选 SSE4.2/PCLMULQDQ，ARM64 可选 CRC/PMULL，均有 portable fallback；BLAKE3 与 registry canonical digest 不依赖主机端序。压缩 codec、SIMD typed evaluate、异步 positioned I/O 或 `io_uring` 只通过稳定 SPI 接入，必须保留 portable/pread 路径。默认选择由真正持久磁盘、相同结果/耐久性/预算的 A/B 决定，不能以 tmpfs、热页缓存或单架构结果替代 HDD 与双架构门禁。

## 验证门禁

1. wire golden：空/非空 registry、Base/Run、v4/v5/v6；序列化确定且双架构摘要一致。
2. 兼容：既有 v1–v5 fixture 原样打开，升级后旧文件保持 unbound；新发布 v6 可重启、备份和恢复。
3. corruption：未知 contract、非法 digest、非 Columnar binding、unknown field、版本与 range coverage 不一致全部 fail closed。
4. 资格矩阵：exact match 才 Eligible；missing、empty、digest mismatch、unsupported format 均 Unavailable 且 authority 结果不变。
5. 混合 generation：bound 新 Base/Run 与 unbound 旧 source 同时存在，更新、删除、类型变化和所有 snapshot 对独立 MVCC oracle 无漏行。
6. 资源/I/O：不合格 source 在资格阶段不得产生 typed extent read；错误、取消和 fallback 的 reservation 全部归零。
7. 非功能：全 workspace test、clippy、formal/architecture、文件行数、x86-64 构建与 ARM64 编译/原生执行门禁；持久磁盘报告明确设备、文件系统、缓存状态、source/leaf bytes/calls 和 CRC/codec dispatch。

## 后续实现顺序

1. 实现 v6 model、验证、兼容读取与新输出 binding。
2. 暴露只读的逐 source eligibility，并完成重启/混合 generation 测试。
3. 将 ADR-0168 的物理 ordinal 映射为稳定 ResourceID 候选。
4. 先补齐所有 fallback/delta 候选，再批量 point-resolve MVCC winner，最后用当前 projector 对权威 payload 复算谓词。
5. 在真正 HDD 上分别验证统计小读、extent 合并、压缩与 SIMD；只有置信区间、P95/P99 和维护债务共同通过才改变默认值。

## 非完成声明

本 ADR 的兼容和安全证明已实现：新 Base/Run 绑定完整 registry digest，v4/v5 文件保持 unbound，v6 发布统一携带 canonical range coverage；打开时仅向 exact-match reader 注入 typed registry，不匹配 reader 使用保留 authority/page/filter/compression 能力的 authority-only runtime。测试覆盖 Run 与 checkpoint Base、重启时 digest mismatch、旧新 Run 共存及 MVCC 历史、未知 contract 和把 v6 binding 回填到 v5 的失败关闭。

这不等同于最终 typed MVCC 查询、物理 HDD 认证或原生 ARM64 认证。ADR-0170 第一阶段已完成文件内字段候选到 ResourceID 的映射和 fallback group 补集；跨 source 补集、winner resolve 和 Engine 权威复核仍按后续顺序推进。
