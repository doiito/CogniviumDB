# ADR 0371：按实际 run 上界约束全文归并准入

- 状态：Implemented；原计划及第4窗口真实反例已复现，62项组件及strict Clippy通过，真实八槽/持久投影门禁待完成
- 日期：2026-10-06
- 关联：ADR-0194、0357、0368

## 证据与问题

第八槽源码`53151d7a`的真实Engine/HTTP专项通过后，33窗口测试以正式soak默认4 GiB父预算执行，
在索引生命周期入口返回`INDEX_MEMORY`。失败链于03:04:06 UTC退出101，现场及日志保留在
`target/verification/adr-0368/tmp/.tmpxW9icN`与`permission-real-model.log`。
此前8 GiB的独立Engine夹具通过不证明整个八槽配置可组合，不能靠增大预算绕过该反例。

全文profile的单记录上界为64 MiB；run spec附加三类标识和固定头。现有普通和profiled plan即使
已经证明最多一个run，仍以默认16路计算归并内存：`16 * (67,121,216 + 12,544) + 67,121,216`，
即1,141,261,376字节，超过3 GiB原生模型常驻预留后剩余的1 GiB，尚未计入其他owner。
需先用计划反例及窗口/父子池诊断确认，不把逻辑reservation解释为实测RSS。

## 决策与算法

1. 保留外排run大小、所有记录/文档/position限额、页格式、模型预留、查询预算和4 GiB父预算。
2. 两条plan路径共用纯函数：`effective_fan_in = min(policy.fan_in, max(2, maximum_runs))`。
   profiled路径取primary与auxiliary run上界的最大值；无profile路径使用原保守maximum_runs。
   先校验原policy再收紧，非法fan-in不得被修正成合法输入。
3. 冻结后的fan-in统一用于merge pass、scratch entries、内存和builder执行；不只降低计费数值。
   实际run不超过已证明上界，后续pass只减少run数，因此没有阶段需要更多输入reader。
   上界不少于policy fan-in时完全保持原行为；小于时所有run可一次归并，不增加pass或I/O。
4. 单record大小和final写入工作集仍按原保守公式收费；没有重新解释profile的record形状，也不以
   更小buffer绕过恶意record、source漂移或父子池准入。正常产物与查询语义保持不变。
5. 共通索引测试支持增加有界失败诊断：窗口序号、head、父/索引池used/peak/limit和拒绝计数。
   不输出模型路径、输入文档或凭证；不改变错误处理与业务执行顺序。

此优化只消除不可能同时存在的归并reader预留，不保证任意大配置都能放入4 GiB。
实际大规模run或其他owner相加仍超预算时继续失败关闭，不能自动扩容或缩小工作负载。
第八槽专项仍要求全部33窗口、八槽、原始断言和三个提交前缀，不能用小计划单元测试替代。

## 验证顺序和模块

先在独立`external/plan_tests.rs`加入失败回归：一run和空源的64 MiB record配置、父池3 GiB预留，
剩余1 GiB下计划必须能准入；profiled与无profile路径都覆盖，原实现应失败。
再实现共用fan-in收紧函数，覆盖0/1/2/15/16/17/大量run，确认2～policy之间、pass不增加、
大输入策略不变、非法policy和overflow仍拒绝。所有测试/生产文件保持3,000行以内。

随后执行完整分页全文组件、外排故障/变异/逐字节oracle、index-runtime、严格Clippy、架构/文档，
并显式重跑真实Engine/HTTP/33窗口脚本和固定GCC ARM64交叉。代码合并后必须再跑workspace、
production、SDK/C ABI与三组E2E。保留首次失败和新结果，不把预算估算下降冒充物理HDD性能提升。
