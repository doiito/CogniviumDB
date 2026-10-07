# Retention 登记、构建与作用域 I/O 集成计划及验收

- 更新日期：2026-10-08（Asia/Shanghai；日志使用UTC）
- 状态：按先行计划 b0a4d561 已合并；受测8a7559d4完整基础软件链通过
- 主线输入：6cd35883，已记录 b33c907b 的完整基础软件链终态
- 分支输入：feat/retention-runtime-spi；ADR-0393 的 8f1f15df、ADR-0394 的 3d3a6fd2、
  工具观察器 b56b345f、ADR-0395 的 7d6637e6 与基准 b91082fa；最终报告 d2c51baa

## 1. 合并范围与边界

合入统一静态配置绑定、真实构建工厂、冻结计划/完整 seed 验证、共享校验预算、合法空代、
最终 namespace 重开，以及复用原设备账本的同步作用域。Engine 四表测试新增持久源读取
和作用域后再次 FullArtifact，不将私有测试接线说成已公开 register/build 生命周期。

共同祖先 b33c907b；经典三方只读预检表明源码可直接合并，追踪表对主线阶段进度的描述
需要人工按证据协调：保留 b33c907b 的完整终态、新分支专项和旧失败，不整份选 ours/theirs。
合并使用非快进提交，保留先设计再实现历史。用户 .gitignore 不修改、不暂存，摘要仍为
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

## 2. 冻结后的验收顺序

1. 格式、文件行数/依赖方向、正式文档、gate-tools 和全 workspace 严格 Clippy。
2. 完整 workspace/all-target/all-feature 编译与默认并发测试，包括完整 Engine、soak
   功能及既有 660 场真实进程故障矩阵。出现失败即记录终态，后续不提前标通过。
3. 原 GCC 14.2.0 ARM64 全目标/全特性交叉，不替代原生 ARM64 执行。
4. production 全 workspace/全目标/全特性构建，五 SDK、C ABI（ASan/UBSan/LSan=1）、
   MCP 合同，SDK、八配置 daemon 与 MCP E2E。
5. 链末复核源码及实际产物、逐阶段和总终态，再更新本记录与需求矩阵。

主线继续使用独占 target/build-main-0388.zybuLj，在 integration-0395 唯一持久目录保存
日志、实际 Cargo JSON 产物摘要及 TMPDIR。Rust 1.98.1、固定 GCC 和原 ARM64 musl 链、
jobs=2、原 profile/期限/上限不变，维持 8 GiB 容量安全线，不删除缓存。
执行期间包括文档在内冻结；开发继续用独立工作树/target，性能采样不与编译并行。

## 3. 不关闭的门禁

单次物理 I/O 能力尚未等于公开控制面的完整预算：resident 源候选工作、耗尽后 staging/
sort 清理恢复、Ready 前孤儿恢复、Catalog 历史父预算、共享 artifact lease 与全公开
Rust/HTTP/SDK/MCP 生命周期仍须继续实现。作用域只覆盖显式同步 governed I/O；跨线程、
原始文件调用和多设备路径不能自动算入已验证覆盖。

ADR-0395 的 30 对选择器 CPU 分项只是开销观测，不是完整准入/队列或数据库端到端性能。
新整链也不包括显式真实模型专项、新 policy 的正式配对性能、原生双架构/互换、物理 HDD、
RSS/P99、安全审计和 24h/7d/30d 长稳。production-complete 继续 execution_ready=false。

## 4. 实际合并与冻结记录

主线以9d6eae04非快进合入d2c51baa；唯一冲突为追踪表的新增三行，保留全部证据后解决。
统一顶部与逐项状态，明确b33c907b旧整链通过、新代码专项通过和新组合待验三种层级。
用户.gitignore摘要保持原值且未暂存；没有删除构建缓存或测试现场。

新证据目录为target/verification/integration-0395/persistent.0OODkM/，入口run-software.sh。
受测源码绑定本记录提交后的完整HEAD，执行期间包括文档冻结；源码/实际产物摘要、
原命令、阶段日志及总终态独立记录。本轮已产生独立终态，详见下节。

## 5. 完整软件链实际终态

受测8a7559d49cc58440da13f42aeec0b86f46a9938c，15:04:26 UTC启动，
17:04:10 UTC记录COMPLETE software-chain及TERMINAL exit=0（北京时间10月8日01:04:10）。
全部阶段退出0，原始software-stages.log及各阶段stdout/stderr/command独立保留。

| 阶段 | 实际结果 |
|---|---|
| 格式、架构、正式文档、gate-tools、全workspace严格Clippy | 全部通过 |
| workspace/all-target/all-feature | 15:56:10 UTC通过；主库514项/5忽略（79.49秒），soak 99项/6忽略（233.64秒）；既有660场故障矩阵13项（1411.53秒）通过 |
| 固定GCC ARM64交叉 | 15:56:45 UTC通过 |
| production全workspace/全目标/全特性 | 16:54:23 UTC通过；实际Cargo JSON产物及摘要独立记录 |
| 五SDK、C ABI、MCP合同 | 全部通过；Python53项/1跳过，TypeScript合同/打包通过；C11/C++17共享/静态链接及ASan/UBSan，LSan=1 |
| SDK E2E、八配置daemon E2E、MCP E2E | 全部通过；MCP E2E于17:04:10 UTC结束 |

每阶段及链末均复核冻结源码；受测.gitignore摘要保持原值。Rust1.98.1、固定GCC14.2.0、
原ARM64 musl链、独占target、持久ext4/TMPDIR和8 GiB容量保护保持不变。基础软件链
覆盖ADR-0393～0395合并组合；其后独立分支ADR-0396/0397不在本轮受测代码中。

实际产物以阶段Cargo JSON及各SDK/ABI/E2E入口的路径与摘要为准；后续入口可能重建同名
目标，不能把当前target中的所有文件视为同一个阶段的冻结制品。显式忽略测试不计通过。
链末服务入口和复核的实际production制品SHA256：

- cogniviumd：127092324f89a9c0d1afba6b41b087719fe86ddd3fe2ebe743a6d2713e990aed。
- cognivium-mcp：c0146e52f60a5c694df6a61359e164034471d4e4cafb9d020bb633ad58991fc6。

两者与先前production全特性阶段摘要不同，因为SDK/服务入口随后按各自feature集合
重新构建。原阶段摘要原样保留，当前全目录重验中的此类不同不冒充原阶段摘要通过。
本次继续保留第3节全部未关闭生产门禁，production-complete仍execution_ready=false。
