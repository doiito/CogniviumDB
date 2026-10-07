# Retention 固定逻辑源与融合 profile 验证

- 日期：2026-10-07
- 先行设计：ADR-0391 `a0818b21`
- 实现：`88f91021`，受测时为独立分支`feat/retention-runtime-spi`；后随`59e37fe5`合入
- 范围：ADR-0391第一步；不是完整build工厂、公开register/build或生产认证

## 1. 实际交付

retention-api新增算法中立的固定代际source SPI：authority binding、父预算身份、单表scan
和可融合全表scan。全表默认实现的false停止全部后续表，错误原样传播，空输入也检查期限。
Engine原profile模块替换为capture模块，仅从storage snapshot取得逻辑源；不生成分页shape，
不依赖page-codec/External Sort。Arc生命周期保持固定snapshot pin及metadata收费。

分页适配器在同一父池下先收费profile元数据和编码工作空间，再一次全表流式统计；输出
四个单表视图共同拥有source pin和收费。重放前后复核binding/父池，拒绝wrong-table及
future记录；规范字节统计复用原observe内核，规范key/value、lineage、page wire未改变。
逻辑record的latest_system_from由delta与profile共用，无需额外编码来取得版本上界。

Engine全表扫描把Schedule/Chunk投影融合到一个Resource visitor，Evidence和Claim仍分别
流式读取，不积累完整记录集。真实四表发布/打开/追平/复用回归接入新capture→adapter路径。
原Engine分页profile.rs已迁移并删除，旧文件可由Git恢复；新模块最多299行。

## 2. 证据与边界

证据`target/verification/adr-0391/`：

- `fixed-source.jMGvu2/`首次入口在hash清单阶段因已删除文件仍在Git index而退出123，
  尚未编译/测试。随后暂存确切删除，采集相对HEAD的完整patch；原目录不覆盖。
- `checked.g8qKNJ/`组件通过，但严格Clippy因新增测试的collapsible_if退出101；按建议
  合并条件，不豁免lint，后续Engine/交叉阶段当时未执行。
- `final.48HGLg/`，11:29:18～11:31:01 UTC，COMPLETE/TERMINAL exit=0。
  tracked/untracked源码和实际可执行SHA256于链末及提交前复核，随后提交为88f91021。

| 检查 | 结果 |
|---|---|
| retention-api | 21通过，含默认全表停止/错误/期限 |
| retention-paged | 84通过，含四表/空源逐表shape对照、父池/期限/低内存I/O前拒绝、身份漂移/future/非法record、view停止/错误/错误表与最终owner释放 |
| 跨crate逻辑合同、runtime | 2及9通过 |
| Engine retention | 22通过，4.97秒；融合visitor计数、固定源pin/收费、前置拒绝、历史head及真实发布回归 |
| 全workspace/all-target/all-feature严格Clippy | 通过 |
| 固定GCC ARM64全目标/全特性交叉 | 通过，不是原生ARM64 |
| fmt/架构/正式文档/gate-tools | 通过 |

共138项组件/Engine测试。计数夹具证明全表profile调用Resource visitor一次，逐表基线
调用两次，逻辑记录精确相同。真实数据库在后续写入且Engine mirror清空后，已持有源及
重新捕获旧head均保持原四表结果和authority binding；不是把新head替换成旧head数字。

实际测试产物SHA256：

- API：`8066c38c22477afdaac13034171367c1b674122afb09b85cc22fb508dadfe82b`
- 分页：`63454a70fa30121acb1a6375cecd0328ae0876250d5664787a5024fc9a59b523`
- 跨crate：`5218cd39b60ea79082663c07f29a6126e68a09fa49ceb15cacd702d83a64e8b4`
- runtime：`fc678d5f658d8a50ad28eeb09025ff3f92153a62fff5564c10bd22494dc1ce84`
- Engine：`946b43c713edcfc85b24f93da07ab7210aa94e5471aa027743b9763bd2fa9d86`

固定Rust1.98.1/GCC14.2.0/原ARM64 musl链、该工作树专属target、持久ext4/TMPDIR和
8 GiB容量线。与主线隔离构建并行，仅功能验证；减少一次逻辑visitor不代表物理读取减半、
HDD吞吐改善或P99通过。source metadata收费也不代表完整authority物理I/O累计预算闭合。

## 3. 后续未完成

统一build工厂、登记options绑定、冻结计划、跨阶段硬预算、发布后重开、Ready前恢复、
共享lease及公开生命周期仍按ADR-0391/0387继续。未增加空成功入口，未关闭production profile。

主线1af82bb7的完整workspace在11:19:46 UTC退出101（主库510通过/1失败/5忽略）：
Retention常驻费被装配到codec会话池。ADR-0392在主线先设计后以a9126e7c修复，原会话
归零断言保留；239项专项于11:35:36 UTC通过。本次受测分支不包含该修复，不能以138项专项
覆盖该已知完整组合失败；主线修复专项也不能移记本分支。production/SDK/ABI/E2E、
真实模型、性能/物理HDD/原生双架构/安全/长稳均另行验收。

后续按7d363f52集成计划以59e37fe5无冲突合入主线，与预算分域修复组成新受测树；
完整软件链另见[集成记录](INTEGRATION_0392_VERIFICATION.md)，本报告仍只证明原专项。
