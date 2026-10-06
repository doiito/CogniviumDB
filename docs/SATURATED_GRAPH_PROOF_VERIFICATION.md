# 混合候选饱和图证明验证

日期：2026-10-06。设计`05bfd14b`/`1020bdfe`先于实现`4494515e`。
状态：已实现，增强末态清单后的真实模型33窗口、完整普通回归及production-profile持久投影通过；合入后组合验收未完成。未合入主线。

## 证明合同与模块

- `workload/query_budget.rs`共用不可变计划的output/scan/join/deadline，valid-time保持1，不加大配额。
- `indexes/graph_oracle.rs`核对可信tenant、计划watermark、runtime generation/head、CSR/CSC和非零邻接访问。
  非零expanded仍需非目标Claim的真实graph_proximity；零expanded与该通道并存拒绝。
- 饱和响应的facts须非空、有界、唯一、同租户且满足`Claim::visible_at`。公开固定快照typed查询使用同一
  可见性内核，排除历史、未来、过期和不可检索状态；成功Analyze收据无降级且扫描不越界，结果严格小于LIMIT。
  逐ID集合相等才形成私有构造的证明，不以数量相等代替集合完整性，也不读取Engine私有状态。
- 证明摘要绑定tenant/head/valid-time/generation/访问次数/预算/排序ID，纳入当前查询、GraphRAG、旧基座及
  restore窗口摘要。restore回调重复时核对同一证明对，只入摘要一次；没有证明时不改变旧Core摘要。
- 旧基座的tenant和目标身份由不可变计划锚提供；恢复重绑定复用`bind_query_plan`。
  typed集合查询不再次调用稀疏推理，原一次检索一次acquisition合同保持。

生产排名、图遍历、模型、查询文本、候选上限及磁盘格式未改动，完整profile仍为`execution_ready=false`。

## 已执行验证

固定Rust 1.98.1、原生GCC `/usr/local/gcc-14.2.0`；持久日志根`target/verification/adr-0372/`。

- `graph-unit-final.log`：4项通过（1.71秒），45项过滤；不是完整soak通过。
  真实Database build/activate CSR/CSC generation 2，共享端点exact-entity请求覆盖全部三个可检索Claim，
  原expanded/channel无条件断言拒绝该真实零扩展响应，新完整集合证明通过。seed子集仍有非空图通道。
- 包含Verified/Contested、历史版本、future/expired/rejected/foreign记录的可见性对拍；
  21类facts/trace篡改、可信tenant/缺失计划绑定、runtime generation/watermark及真实新提交head漂移拒绝。
  同基数不同集合明确保留目标Claim后篡改非目标ID，不能由“目标缺失”检查代替完整性负例。
- 查询上限少一/恰好触顶均拒绝，多一通过；扫描预算不足和零计划预算拒绝。11类权威查询收据/ID篡改拒绝。
  facts重排摘要不变；无证明不改变Core摘要；有效证明同时改变authority及distribution摘要。
- `clippy-final.log`：实现及最终真实模型测试增强后的全workspace/all-target/all-feature严格Clippy通过。
  格式、架构/固定工具链和正式文档检查通过。所有修改文件低于3,000行。
- `arm64-cross.log`：固定`/base-devp/rust-builder-linux-musl-14.2.0` GCC 14.2.0，
  全workspace/all-target/all-feature ARM64交叉检查通过（1分21秒）；不是原生ARM64执行证据。
- `real-rotation.log`：显式真实模型33窗口于本轮退出0，1项通过（192.26秒，编译11.66秒）。
  正式RuntimeConfig仍为4 GiB父配额，固定pipeline/native摘要与原失败完全相同；第32/33窗口head 728/748、
  八槽轮转、首窗口锚及各tenant新witness、真实饱和证明、FullArtifact、原库重开与verified backup restore通过。
  新增的第32/33窗口即时重放及重开/恢复的完整查询/GraphRAG摘要对拍通过；三个已提交前缀均重开并重放到728。
  这是原生x86-64 test/debug-profile功能验证，不是production-profile、领域质量或物理HDD性能认证。

## 待完成与历史证据

`4494515e`完整soak/all-features默认并发回归已退出0：47通过/0失败/2忽略（219.74秒），日志`soak-unit.log`，
保留原七槽21前缀/29窗口及全部既有用例；不能替代合入后的完整workspace/production/SDK/E2E。

末态清单先行设计`3f154409`后新增测试专用`sparse_inventory_tests.rs`：独立固定八槽，不从待验证目录或
生产注册表反推期望；每槽唯一Active generation 2、正确provider/artifact，与同次verify中唯一正确generation、
provider及FullArtifact/Structural收据逐一绑定。窗口32/33幂等重放后、原库重开、backup restore、三个提交
前缀恢复复用一次完整verify；稀疏base 725、head 728/748、四文件及非零页/字节断言保留，不增加全库hash次数。
`inventory-unit.log`：2项通过（0.51秒），真实Database构建发布的持久/驻留两类记录派生缺失、重复、错误ID、
provider、generation、state、artifact及scrub深度/物理计数负例，全部拒绝。
增强实现`5881d204`的格式/架构/正式文档、全workspace/all-target/all-feature严格Clippy和固定GCC ARM64交叉通过，
日志`inventory-architecture.log`、`inventory-formal-docs.log`、`inventory-clippy.log`、`inventory-arm64-cross.log`。
`inventory-stages.log`记录06:58:29 UTC真实模型33窗口退出0，1项通过（185.69秒，编译11.95秒），
日志`inventory-real-rotation.log`。固定八槽检查在第32/33窗口幂等重放后、原库重开、backup restore及三个前缀均通过；
原全部稀疏/图证明、窗口摘要、head/基座/增量和预算不变。
`inventory-soak-unit.log`：完整soak/all-features默认并发于07:01:42 UTC退出0，49通过/0失败/2忽略（193.22秒），
保留原七槽21前缀/29窗口。`inventory-projection.log`：production-profile持久投影于07:03:09 UTC退出0，
1项通过（47.54秒，编译39.62秒），默认四类各20,000文档与两路各10,000文档并发未缩减。
原始`projection.juvIZhU3/report.json`绑定`e97d7240`（相对`5881d204`仅文档变化），validation_tier为persistent-capacity；
四类运行时/查询/设备预留归零，并发设备峰值2,987,777,968 B覆盖2,981,814,080 B交叠要求，2次准入/0次拒绝且最终归零。

ADR-0371的两个内存反例、原图诊断`5362d2ee`和所有失败现场保留。持久投影单次每形状只证明容量和守恒，
共享ext4设备型号Virtual Disk，不测物理读完成、没有受控冷缓存或长期时延分布，不是RSS或机械HDD认证。
未知所有者的`:memory:.ses`未更改/删除，报告如实记录source_dirty=true，不宣称clean-tree性能认证。
主线`0d7b6c4e`完整组合使用另一target运行，其结果不能移记此分支；合入后仍需完整组合重检。
主线完整workspace在06:28:24 UTC退出0，含486项主库及660-case进程矩阵，随后进入production构建；
本分支在该功能矩阵结束后才启动真实模型及完整soak，不修改主线活跃源码。
物理HDD、原生双架构、真实模型领域质量/RSS/吞吐/P99、专属故障和24h/7d/30d长稳均未关闭。
