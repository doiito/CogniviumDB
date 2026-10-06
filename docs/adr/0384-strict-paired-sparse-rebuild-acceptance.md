# ADR 0384：严格配对的稀疏重建验收

- 状态：Accepted / design only
- 日期：2026-10-07
- 前置：ADR-0382的单次pilot通过，但两臂bundle部署路径不同；ADR-0383容量保护已实现

## 不变的验收目标

正式性能比较保留head1495/gen2备份、256条、60秒generation期限、4 GiB父内存及模型/线程/batch。
每对只准备一次经过原pin验证的私有模型bundle，两臂使用同一路径、相同native/model/pipeline；
分别恢复数据库，创建各自会话与投影缓存。对照仍是disabled和recovery-populated，不能当作
enabled全冷场景。原始两个独立测试和历史失败保留，新夹具不删除或弱化其断言。

## 模块设计与先后顺序

1. 新增纯Rust配对计划模块：Pilot只允许1至4对，Formal只允许30至128对，显式模式和数量；
   顺序AB/BA交替，索引越界拒绝。收据汇总拒绝缺臂、重复、乱序、身份混用及失败被成功覆盖。
   模块不依赖模型/数据库/文件系统，算法合同可用同一Rust/GCC工具链独立小规模测试。
2. 稀疏配对配置模块冻结两份LearnedSparseConfigDocument，除document_reuse外逐字段严格相等；
   验证两份完整摘要确实不同。bundle/native路径、provider字节、内存/期限、线程/session等任何
   额外差异都拒绝。外层RuntimeRoots允许不同并独立记录；不把配置摘要伪造为同一个值。
3. 单臂执行模块复用固定重建的源校验、active generation2/provider、verify不增加推理、
   generation3/commit1496、完整256条和启用臂实际命中证明；操作计时只覆盖原build调用。
   Restore/Open/SourceVerify/Build/ResultVerify/Close分别为明确阶段；错误输出稳定码，保留
   已完成阶段、wall与推理/外排计数。即使A失败也运行B，最终整组失败；panic单独记为失败，
   不把panic或缺失的结果转换为成功。失败pair现场保留，成功pair由其专属TempDir回收。
4. 每臂必须验证资源生命周期。Database现有公开metrics只能观察关闭前，不能证明关闭后归零。
   在hdd-benchmark特性下提供只读Database资源观察句柄，仅克隆现有账本、不持有Database、
   模型、缓存或任何reservation；不暴露增加预算、申请permit或清空缓存的能力。
   drop Database后从同一账本检查retained used、I/O in-flight/queued、容量reserved全部归零。
   默认服务不编译该测试观察入口；故障/关闭/最后owner归还需独立单元测试。
5. 两臂收据包含pair序号/顺序、模式、source snapshot、两份配置摘要、模型/pipeline/native身份、
   原60秒/4 GiB、缓存状态、各阶段结果与关闭后资源证据。系列头绑定源码/dirty、实际测试程序
   SHA256、profile及架构。缺身份/配置漂移/原断言失败均不能计算正式统计或关闭门禁。

## 验证计划与容量边界

先验证纯计划的上下限/顺序/重复和漏样本/失败保留，配置逐字段漂移与只读observer生命周期；
再显式真实模型pilot验证共享bundle、独立恢复、失败保留和收据；最后至少30对AB/BA。
数据库回归、完整workspace/all-target/all-feature、严格Clippy、production、SDK/ABI/HTTP/E2E
仍必须重新验收；脚本使用ADR-0383容量保护，CARGO_INCREMENTAL=0，固定Rust1.98.1/GCC14.2.0。
磁盘低于大型构建安全线时不运行大型Cargo构建，不清理未经授权的共享缓存；小规模纯计划
测试不链接数据库或模型、不得冒充完整集成通过。未编译或未实跑的实现明确标记待验证。
正式发布仍需原生ARM64/互换、物理HDD、领域质量、RSS/P99/长稳/安全证据；execution_ready=false。
