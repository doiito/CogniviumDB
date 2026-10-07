# 跨阶段同步构建 I/O 作用域验证

- 日期：2026-10-07
- 先行设计：ADR-0395 629014e7；性能/清理债务补充 0988dc88
- 实现：7d6637e6；CPU 基准 b91082fa
- 状态：459 项专项与 CPU 选择器分项完成；已随9d6eae04合入，新组合整链另验；不是完整构建控制面或生产认证

## 1. 实现与真实覆盖

DeviceIoScopedOperation 复用原设备 observer、原子 ticket、permit 和调度域，支持同一
账本的多个同步 run；Clone 不补充额度。固定 thread-local 槽不建立无界栈，非 Send 私有
guard 在正常、错误和 unwind 后解除绑定。不同实际设备域、不同显式 observer、嵌套 scope
均拒绝，不按设备标签猜测身份。scope 外原有句柄恢复正常访问。

permit 捕获准入时的账本，scope 返回后完成/取消仍正确归属。原 deadline、只读拒绝、
低内存、未准入预约回滚、seal 前未结算拒绝和最后 owner 释放继续执行。
只读 flush 也检查同一 scope；原 metadata 分类不是文件系统只读沙箱。

真实分页工厂测试以原 LocalArtifactStore/ScratchRoot 句柄完成 profile、sort、发布、
staging scrub 和最终 FullArtifact；实际 read/write/metadata 非零，无未分类 data。
根据完整运行实际额度设置少一个字节、少一次 metadata admission，两种情况均不能返回
候选。封存账本后再次验证同一 provider 成功，原构建收据不增加。

Engine 原四表测试先 checkpoint，再以作用域覆盖固定 authority 捕获、profile、实际发布和
最终打开；发布前证明源 backend 读取非零，结束后原 catch-up/install/reuse 仍通过。
没有改原 10 秒 deadline 或原内存上限，没有重建快照或替换持久句柄。

## 2. 功能证据

持久目录 target/verification/ 下保存完整源码/patch、实际 Cargo JSON 产物摘要和原命令：

- adr-0395.TT4Yw4：初轮 governor 54 项通过，14:19:22 UTC 退出 0。
- adr-0395/checked.1BSCUa：首轮完整专项链 14:33:00 UTC 退出 0。
- adr-0395/cpu.lG9fEO：新增基准的恒定 assert 被严格 Clippy 拒绝，14:38:14 UTC 退出 101；
  改为明确 debug 配置拒绝分支，没有增加 lint 豁免，旧失败保留。
- adr-0395/cpu-checked.iAHoGa：production 基准真实产物和 30 对采样于 14:40:33 UTC 退出 0。
- adr-0395/final.3x8qGz：受测 b91082fa，14:43:13～14:47:09 UTC，完整专项链 COMPLETE /
  TERMINAL exit=0；源码和实际产物摘要在回填前复核。

| 检查 | 通过数量或结果 |
|---|---|
| common / page-codec / resource-governor | 69 / 21 / 54 |
| External Sort 单元/故障矩阵/codec合同/进程恢复 | 33 / 2 / 2 / 1 |
| index-artifact-local | 62 |
| retention-api / catalog / paged / 跨 crate / runtime | 21 / 33 / 103 / 2 / 12 |
| Engine Retention / resource-governor | 22 / 22，4.97 / 2.12 秒 |
| 全 workspace/all-target/all-feature 严格 Clippy | 通过 |
| 固定 GCC ARM64 全目标/全特性交叉 | 通过，不是原生 ARM64 |
| fmt / 架构 / 正式文档 / gate-tools | 通过 |

共 459 项 Rust 专项；默认忽略的其他性能实验未执行。该范围不是全 workspace 测试。
Engine 测试 SHA256：db8d10dd07e5f0d95ab6b357e8b175f17ce1f79c1fa299beb9c95794ecbc4b44。
Rust 1.98.1、GCC 14.2.0、原 ARM64 musl 链、分支独占 target、持久 ext4/TMPDIR、8 GiB
容量保护保持不变。所有新增文件远低于 3000 行，不增加第三方依赖。

## 3. CPU 分项，不是性能认证

production 测试产物 SHA256 为
1e13ae3a4694c61fda9043c6e4f46f2267fc25413a1c25c36d8e746d48170252。
selection.json 保存原始样本、配对区间、机器/编译器/持久卷及共享主机限制。每臂固定
200,000 次 observer 选择，预热后 30 对交替执行；期间未并行本任务的编译。

| 路径 | 原显式选择均值 ns/次 | 新选择均值 ns/次 |
|---|---:|---:|
| 无 observer | 0.4667 | 2.0375 |
| 已有显式 observer | 11.7588 | 9.8134 |
| 激活 scope，与同账户显式选择比较 | 11.8997 | 9.9225 |

无 observer 的选择器增加约 1.57 ns/次，不能宣称零成本；由于极小基线，约 350.8% 的
相对变化仅属于选择器，不是数据库回归百分比。另两路径测得较低选择时间不能当作 I/O
或数据库提速，机器码布局与共享主机均可能影响结果。尚需完整准入/队列和端到端 A/B、
原生 ARM64、物理 HDD 与尾延迟验证；不因本次分项更改算法或压缩默认值。

## 4. 继续开放的完整产品要求

能力已实现且真实路径组合可用，但公开 Retention build 必须强制贯穿各阶段，不能让调用者
选择漏掉 run。resident 源候选/投影工作仍需独立累计预算；I/O 限额不能约束纯内存扫描。
同步 scope 不自动覆盖未治理文件调用、后台线程、其他进程或多个设备，不宣传为插件沙箱。

额度/期限耗尽会阻止 Drop 内的治理清理。已有 staging/sort namespace reconcile 可接续，
但耗尽后的完整清理恢复矩阵尚未闭合，不能绕过限额清理或声称零磁盘残留。Ready 前孤儿
恢复、Catalog 历史父预算、共享 lease、Rust/HTTP/SDK/MCP 完整生命周期仍待实现。

主线 b33c907b 的独立完整基础软件链已于 14:19:33 UTC 通过，由主线 6cd35883 记录；
这不是本分支新组合通过。合并后按独立集成计划重验；真实模型、新 policy 配对性能、
原生双架构/互换、物理 HDD、RSS/P99、安全与长稳仍开放，execution_ready=false。
