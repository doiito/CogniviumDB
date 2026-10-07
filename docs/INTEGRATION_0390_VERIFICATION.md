# Retention 逻辑、可变 SPI 和打开工厂主线集成

- 日期：2026-10-07
- 状态：`1af82bb7`完整workspace失败（11:19:46 UTC，exit=101）；按ADR-0392修复预算域，后续阶段未执行
- 输入：主线`f4b26fde`；独立分支`f3f3d6f5`
- 相关设计：ADR-0387、0389、0390；缓存隔离ADR-0253

## 1. 集成范围与不变项

按已验收依赖顺序纳入逻辑合同下沉`5d15a885`、受治理准备/lineage/可变SPI`ca62a535`、
打开工厂/动态Active实例`08d23376`。分支最后130项专项、全workspace严格Clippy和
ARM64交叉通过；主线`59457c3b`的基础软件顺序链已通过。这两项都不能替代新合并源码。

不更改持久格式、规范字节、索引算法、默认内存上限、期限、编译profile或测试断言。
不开放尚无共享lease保障的回收，不移除备份commit guard，不把Ready/Retired伪装Active。
build工厂、公开生命周期/控制API、历史预算等仍按原始方案与ADR-0387继续。

## 2. 合并与证据所有权

先检查三方差异，使用非快进合并保存实现/先行设计历史。文档以实际最新主线验收和分支
专项为准，明确合入提交及新组合待验收；原反例/失败记录不删改。若有源码冲突逐项审查，
不能用整树ours/theirs抹去任一侧工作。

用户唯一主线dirty文件`.gitignore`不修改、不暂存；其SHA256保持
`0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e`。
不读写其他工作树未归属文件。合并后记录固定HEAD和tracked文件SHA256，执行期间包括
文档在内不再编辑；实际Cargo JSON和产物SHA256绑定成功编译，不引用猜测的可执行路径。

主线继续使用只属于自己的持久构建根`target/build-main-0388.zybuLj`，不复用分支target。
新报告和TMPDIR在`target/verification/integration-0390/`唯一目录，旧主线/分支日志保留。
Rust1.98.1、GCC14.2.0、既定ARM64 musl链、CARGO_INCREMENTAL=0、8 GiB容量保护不变。
不因容量不足擅自删除缓存或降低门槛。socket阶段按已有明确批准在可绑定环境运行。

## 3. 验证顺序和范围

1. fmt、架构/文件行数/工具链、正式文档、gate-tools；全workspace/all-target/all-feature严格Clippy。
2. 完整workspace/all-target/all-feature编译与测试，保留默认测试并发，包含真实660场故障矩阵。
3. 固定GCC ARM64全目标/全特性交叉，明确不等于原生ARM64。
4. 原production profile全workspace/all-target/all-feature构建；五SDK合同/可复现包、C ABI
   （含ASan/UBSan/LSan）、MCP合同；SDK、八种daemon配置、MCP真实E2E。
5. 链末核对源码身份、终态和每阶段退出码，再更新追踪矩阵；任何失败保存并按设计修复后重验。

这条链仍不含被显式忽略的真实模型专项或新版30对性能；它们后续独立执行，性能采样不得
与编译/其他负载并行。共享ext4 Virtual Disk不是物理HDD证据。原生双架构/互换、HDD、
RSS/P99/质量、安全和长稳仍开放，production-complete.execution_ready保持false。

## 4. 合并记录与执行入口

三方共同祖先`59457c3b`。本机Git不支持新式merge-tree --write-tree，改用既有三方只读
预检；实际合并仅REQUIREMENTS_TRACEABILITY.md的主线/分支引言冲突，逐项保留最新
主线终态及分支专项证据。Rust/manifest/脚本无文本冲突；合并提交`39ab5add`。
合并后用户`.gitignore`摘要不变且仍未暂存；代码无其他dirty。

新验收证据根`target/verification/integration-0390/persistent.SfupiB/`，入口
`run-software.sh`；冻结受测HEAD写入`source.txt`，阶段状态见`software-stages.log`。
开始后文档也保持冻结，只有实际终态才补充通过/失败结果；旧`59457c3b`整链及分支
130项专项不替代新组合。此前并行的两条验证链均已终态，无同target编译竞争。

首轮`persistent.SfupiB/`的静态/工具/严格Clippy和完整测试编译通过。workspace主库为
510通过/1失败/5忽略：checkpoint/reopen的codec会话used为5279 B而不是0。
原因是Retention常驻收费被装配到codec专属子池；保留原断言，按ADR-0392进行实际预算
分域。workspace于11:19:46 UTC退出101，ARM64交叉及production/SDK/ABI/E2E未执行。
终态后tracked源码摘要仍匹配，用户`.gitignore`未改变；不再表述为验收在途。
