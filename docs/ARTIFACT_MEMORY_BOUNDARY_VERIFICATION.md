# 制品启动与发布后真实内存边界验证

- 日期：2026-10-08（日志UTC）
- 先行设计：d7276bfe，ADR-0400；ADR-0399按计划以4a0f3cf5合入
- 实现：3065e17d；151项专项及严格/交叉/静态/工具门禁通过
- 范围：专项，不是新组合完整workspace、生产认证或性能证明

## 原失败与实际修正

受测753e4742的integration-0399.841ldpcc于01:14:45 UTC失败：主库518通过、
1失败、5忽略。原online_memory_rejection测试把制品池设置为1字节，尚未进入
在线构建就被新增启动清理准入拒绝；这是正确收费，不能绕过或增大生产默认值。
workspace实际退出101、旧runner终态1均保留，后续production/SDK/E2E未执行。

现在空库1字节启动拒绝独立测试；原active artifact启动拒绝及namespace不变断言保留。
在线夹具以显式4 MiB启动，在真实发布完成后、实际open之前，持有同一制品池的
MemoryReservation，使有效余量严格为1字节。不是换池、伪造错误或提前在staging拒绝。
验证真实ARTIFACT_MEMORY、manifest/snapshot准入0、拒绝1、Catalog无generation、
Engine/WAL head均不变、generation已隔离、释放费用后子池/最终父池归零；重开后
head仍不变，原同key重试成功得到generation 2。原生产cap、deadline和wire均不变。

LocalArtifactStore新增只读load_memory_budget借用，返回实际固定SharedMemoryBudget；
组件证明shares_account及真实祖先charges_to、占费拒绝前零内容I/O、释放后同一store
读取成功。外部工作reservation不伪装manifest/snapshot准入计数，不提供换池setter。

测试压力独立136行模块，只在cfg(test) Published路径触发；无生产Database字段/分支。
账户身份、线程隔离、单次触发、RAII释放和unwind后同线程重新arm均有实际反例测试。

## 源码与实际产物绑定

持久ext4证据：target/verification/integration-0400.KxZRYfHY/special.foaIZj9o/。
受测为4a0f3cf5加tracked patch和两个归档的新文件，随后原样提交为3065e17d。
保留head、dirty、tracked.patch、untracked.tar、完整源码SHA、实际Cargo JSON、
原阶段测试程序路径/SHA、每阶段命令和stdout/stderr。所有stage前后检查源码不变；
提交前再次复核源码及两个产物SHA通过。未复用旧分支或不同feature产物冒充本轮证据。

| 阶段 | 实际结果 |
|---|---|
| 制品完整组件 | 79通过、3忽略；15.10秒 |
| Engine制品内存 | 7通过；1.29秒，包含原在线失败及新增启动/作用域测试 |
| Engine provider内存 | 4通过；0.91秒 |
| Engine资源治理 | 22通过；2.18秒 |
| Engine retention前缀 | 22通过；5.02秒 |
| 实际retention补充（排除已跑前缀） | 9通过；0.78秒，覆盖API授权、authority准入、WAL前拒绝及持久原子性 |
| 持久索引生命周期 / 幂等 | 7 / 1通过；3.53 / 0.34秒 |
| 全workspace全目标全特性严格Clippy | 02:53:06 UTC退出0 |
| 固定GCC14.2.0 ARM64交叉 | 02:53:47 UTC退出0，不是原生ARM64运行 |
| fmt / 架构3000行 / 正式文档 / gate-tools | 全部退出0 |

主专项02:53:59 UTC COMPLETE / TERMINAL exit=0；补充02:55:26 UTC退出0。
79项组件加72项不重复Engine/API专项，合计151；显式忽略项不计通过。
新增组件测试57行、压力模块136行，原Engine测试247行，未扩展engine.rs。
Rust1.98.1、GCC14.2.0、原ARM64 musl链、独占target、jobs2、持久TMPDIR和8 GiB容量
保护保持不变，.gitignore用户原改动未提交。虚拟ext4不是物理HDD。

实际测试产物SHA256：

- artifact：ca5f0d0cb054bc1ae625bab59293fcf8f0590edffe85046c297590dd6dc31e4f。
- Engine：f01fe19e973c78a17d2ccc6ea4c0a6da7d4e2884a224d9cc3c577c2e6ee635b3。

## 新组合与全产品边界

完整新组合按INTEGRATION_0400冻结后独立执行；本记录不提前记完整workspace、
production、SDK/ABI/MCP合同或全部E2E通过。新runner必须传播实际非零stage退出码。
公开Retention生命周期、Ready前恢复/历史预算、共享lease及有界quarantine嵌套树清理
仍待实现。真实模型/质量/RSS/P99、严格配对性能、双原生/互换、物理HDD/设备断电、
安全及24h/7d/30d长稳均未关闭；完整production-complete仍execution_ready=false。
