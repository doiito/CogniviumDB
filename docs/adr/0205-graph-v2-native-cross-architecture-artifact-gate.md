# ADR-0205：Graph Analytics V2 双原生产物互认硬门禁

- 状态：Accepted（已实现，远端双原生证据待运行）
- 日期：2026-09-16
- 关联：ADR-0031、0038、0175、0191～0204

## 问题

通用数据库 backup 的 x86-64/ARM64 双向互认能覆盖 WAL、Storage 与当前在线索引，但不能自动证明独立的 Graph Analytics V2
六文件分页格式在两种架构上逐字节稳定。该格式包含浮点算法结果、整数编码、压缩页、CRC、根目录和 Manifest；仅交叉编译、单架构
单元测试或两端各自成功打开自己生成的文件，都不能排除架构相关字节序、硬件 CRC 分派、浮点执行顺序或未规范集合遍历造成的漂移。

## 决策

1. 建立独立、固定输入的 Graph Analytics V2 portable fixture。输入包含两个 tenant、确定顺序的四条边，以及 PageRank、PPR、WCC、
   Louvain、Leiden、精确 degree centrality 和 Jaccard similarity 七类 job。descriptor、generation、source snapshot、codec、分页和外部构建
   上界全部固定并纳入既有摘要链。
2. x86-64 与 ARM64 原生 quality job 分别执行同一个 producer。producer 必须经正式 `IndexMemoryRuntime`、external workspace、
   `LocalArtifactStore` 发布路径生成六文件 generation，不允许测试代码自行拼装格式；发布完成后写入一个有版本的、有界 locator，记录 producer
   架构、descriptor、规范配置、artifact key 与 Manifest digest。
3. 对端原生 consumer 先比较本架构与对端 fixture 的 Manifest digest，要求同一输入逐字节确定；再只把 locator 当作定位信息，调用
   `LocalArtifactStore::open_range` 重新校验 Manifest 和全部文件摘要，通过 provider/runtime 正式打开。
4. consumer 对六文件执行 `verify` 和 `FullArtifact` semantic scrub，并逐 tenant 查询七类 job 的预期行数与 source snapshot。CRC backend
   在 consumer 显式选择 portable；producer 的格式不得依赖运行时选择的 x86 PCLMUL 或 ARM CRC backend。
5. producer/consumer 脚本拒绝相对路径、根目录、错误存在状态和相同 producer/consumer 架构。该门禁验证格式正确性与可移植性，不产生
   HDD 性能结论；fixture 位于 CI runner 的持久工作临时目录也不能作为物理 HDD 证据。

## 模块边界

- portable fixture 是 crate 外部集成测试，只使用公开 Provider、Runtime、ArtifactStore 与 Index API，避免把门禁耦合到格式私有函数。
- shell 入口只负责参数和执行模式，产物构建、摘要验证、semantic scrub 与查询断言都在 Rust harness 中完成。
- fixture locator 不复制数据文件摘要或接受调用方指定路径；权威文件集合仍来自已签摘要的 Manifest。

## 硬门禁与证据边界

- 两个 quality producer、两个相反架构 consumer、同输入 Manifest digest 相等、六文件全量 scrub 和七类查询任一失败即 CI 失败。
- `uname -m` 与 `rustc -vV` 必须同时证明 native target；QEMU、cross build 和 x86 本地结果均不能替代 ARM64 原生结果。
- 只有同一提交的远端四个相关 job 实际成功后，需求追踪表才能把该项从 Partial 提升为 Passed。账户计费、runner 不可用或 job 未启动时
  必须保持 Partial，不能把门禁“已配置”写成认证“已通过”。
