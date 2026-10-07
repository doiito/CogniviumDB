# 有界目录枚举与耗尽清理恢复验证

- 更新日期：2026-10-08（Asia/Shanghai；下列日志时间为UTC）
- 先行设计：ADR-0397，2962b38d；峰值预算细化cc4ccee2，阶段内存夹具ece71f21
- 实现：9f2e64ea，feat/retention-runtime-spi；本次专项时尚未合入主线
- 状态：323项专项、全workspace严格Clippy、ARM64交叉与静态门禁通过

## 实现与实际覆盖

resource-governor新增共通GovernedDirectory，每批最多64个条目，在打开/枚举前收取父内存
与metadata额度。批次拥有不可移出的内存收费，保留非UTF-8名字及不跟随链接的类型；错误
封闭游标，EOF不重复收费。一次批准入是有界逻辑操作，不等于精确系统调用数或RSS。

external-sort复用此能力及原512 KiB预付额度，保留完整验证后删除的两遍流程。artifact
staging拆出独立reconcile模块，先预留完整工作峰值，再流式验证；至多保留4096个UUID，
全部候选通过后才删除。普通代际、未知名字、符号链接及非法成员保持原保护语义。
不增加生产默认内存额度；清理准入指标独立记录。

专项覆盖句柄/批次独立所有权、父池归零、metadata拒绝、期限、非UTF-8及类型边界。
130项候选中途拒绝、70项合法候选混入未知项、4097项超限均保持零删除；四项候选清理
中途再次耗尽后，新账本能清掉剩余目录，旧收据保持不变。legacy外部代际名字原样保留。

真实Retention构建在多组metadata切点及排序重放期限到期时拒绝发布，确实留下staging/
scratch债务；新的有界账本可恢复清理。额度仍不足的首次重试被拒绝，充分重试成功；
已发布代际和独立哨兵代际内容保留，旧构建/新清理收据互不修改，共享父池最终归零。

## 受测源码与终态

证据位于target/verification/adr-0397/，含原命令、逐阶段日志、受测HEAD与patch、
全部tracked/untracked源码摘要、实际Cargo JSON产物及SHA256、工具链和持久盘挂载证据。

| 目录 | 结果 |
|---|---|
| initial.v9a9jU | 编译通过；四项旧小内存夹具在新增合法启动清理准入处被拒绝，16:16:01 UTC退出101，失败保留 |
| checked.tZQ6bN | 321项专项及严格/交叉/静态门禁通过，16:32:18 UTC退出0 |
| final.vP87Un | 补充候选超限与清理中途耗尽测试；全部323项通过，16:43:22 UTC COMPLETE及TERMINAL exit=0 |

最终受测ece71f21加工作区实现，提交为9f2e64ea。提交前源码、组件和Engine实际产物
摘要全部复核通过。组件274项：external-sort 33+2故障+2 codec+1进程、artifact 68、
resource-governor 61、retention-paged 105+2跨crate。另有Engine retention 27项
（5.33秒）及Engine资源治理22项（2.12秒）。这是专项覆盖，不是完整workspace测试。

旧加载测试使用既有只读打开端口保留原小额度；真实发布测试保持可写打开，在启动后持有
内存压力，使最终读取的可用额度仍精确为原阈值减一。生产限额和拒绝断言没有放宽。

Rust1.98.1、GCC14.2.0及原ARM64 musl链、独占target、持久ext4/TMPDIR、8 GiB容量线
保持不变；五个新增文件最长269行。固定交叉检查不等于原生ARM64运行。

## 仍未关闭

清理仍按目录治理fs::remove_dir_all；本次切点在治理操作之间，没有证明递归unlink
内部遭遇SIGKILL或断电时的恢复。external-sort owner与成员删除顺序的中断安全、逐成员
删除额度、控制面强制清理账本、Ready前孤儿处理、历史预算和共享lease继续开放。

本次功能时间不作为性能提升证据；双原生、物理HDD、真实模型质量/RSS/P99、安全及
24h/7d/30d长稳未关闭，完整生产profile仍为execution_ready=false。

2026-10-08后续：上述递归清理缺口已按ADR-0398先设计再实现ee4ed7a1，所有实际启动/
Drop改为逐成员治理及owner-last；428项专项含真实信号中断通过，见
[逐成员清理验证](MEMBER_GOVERNED_CLEANUP_VERIFICATION.md)。本记录仍绑定9f2e64ea，
后续代码不是本轮旧证据的覆盖；真实设备断电和完整生产门禁继续开放。

2026-10-08集成回填：按c3ab4855先行计划将ADR-0396～0398合入主线；新完整组合
独立待验，见[集成记录](INTEGRATION_0399_VERIFICATION.md)，本报告323项不移记为整链通过。
