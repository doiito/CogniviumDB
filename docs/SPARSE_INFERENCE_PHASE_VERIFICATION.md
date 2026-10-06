# 稀疏推理阶段观测验证

日期：2026-10-06。状态：Partial；独立分支实现，尚未合入主线。

## 顺序、边界和实现

先行设计ADR-0380在bb0d74e5提交；9265bbbb实现固定四阶段观测，1a2060bb修正测试夹具的新增字段。
独立execution_metrics模块记录admission/preparation/forward/postprocess的尝试、错误、期限错误、
总/最大时间，以及输入条目、有效token和padding后token数量。
每批局部Duration累计，返回时一次合并饱和原子计数；跨批总量内部保留纳秒，到snapshot才转微秒。
计数/纳秒均不回绕；纳秒上界约584年。并发快照不是跨字段原子事务。
正常成功/错误返回有统计，panic不被伪装为这两类完成，也不新增catch-unwind改变语义。

postprocess包含原生输出张量释放，防止大张量清理遗漏；未执行阶段保持零。
公开模型SPI、identity、输出、错误码、deadline和session归还语义不变。
Engine仅追加整数构成的嵌套execution快照；不包含业务文本/ID/路径或原始错误消息，
无新网络或外部遥测。固定备份测试还证明verify不消费模型调用，并输出同次构建阶段差分；
lifetime_max_us明确是生命周期最大值，不错误地对最大值做差。

## 当前验证

日志根target/verification/adr-0380/。受测源码在recheck/source.txt固定为1a2060bb，
dirty.txt保留原有:memory:.ses，未对用户文件作清理。

- adapter初轮21项单元及1项原生隐私进程测试通过，1项CPU测试显式忽略；
  包括一次调用/原样错误、失败前进度、未执行阶段、纳秒累计、饱和及8线程800次归并。
- Engine/config的12项测试通过，新增嵌套metrics的字段数量与整数合同检查。
- 初轮全workspace严格Clippy在soak测试夹具缺少execution字段处失败，日志保留。
  1a2060bb补齐该字段后，在recheck/重新运行，不覆盖原失败。
- recheck/clippy.log：全workspace/all-target/all-feature严格Clippy通过（1.70秒）。
- recheck/fixed-rebuild.log：60.928秒超时，240/256条完成，31次forward最后一次期限失败；
  源总耗时58.079秒，其中admission 125微秒、preparation 0.110588秒、forward 52.492657秒、
  postprocess 5.469150秒。输入248条（包含失败批），有效token 29,556、padded token 30,816。
  forward约占源耗时90.4%；阶段数据定位实际瓶颈，但没有修复期限失败。
  失败副本adr-0378/real-model/.tmpnhA8TY保留。生命周期最大值不当作本轮最大值做差。
- 真实模型Engine及数值专项通过（28.46秒），同时验证成功阶段数、输入/padding计数、
  过期前置拒绝无模型工作、后处理预算错误、超长输入准备失败无forward，以及session归还。
- 固定GCC 14.2.0 ARM64交叉（15.38秒）、格式/架构/正式文档通过；交叉不等于原生ARM64执行。
- production优化profile的30对×100,000批CPU测量通过，四阶段观察和汇总新增
  P50/P95为171.862/389.775 ns/批；无native forward、模型RSS或HDD I/O，不是实际服务SLA。
  全链于13:40:37 UTC结束，总退出1，保留固定快照失败而非把后续通过冒充全绿。

此前f662c755固定重建仍超时、完整主库501通过/1失败/5忽略的证据不改写；
隔离compaction用例和普通soak通过不抵消完整组合失败。
本次只是增加诊断，不宣称已修复重建时限，也不从计时快照推断CPU占用、RSS或HDD吞吐。

## 后续决策

原60秒期限、4 GiB父预算、head 1495备份、model/pipeline和256条数据不变。
同次阶段实测支持优先减少重复forward。后续ADR-0381已按先行设计实现可选、父预算治理的文档结果复用，
复用共通BoundedCache，不伪造原推理usage、不缓存Query、不修改索引格式，
启用臂固定重建及65窗口通过；独立证据见[文档复用验证](SPARSE_DOCUMENT_REUSE_VERIFICATION.md)，不回写本项旧失败。
冷cache仍需真实推理，A/B两臂须明确配置摘要差异，不把warm路径当作全冷SLA。
仍须原65窗口/六前缀、第二轮重开/backup restore及完整软件组合。
原生ARM64/双向互换、物理HDD、真实领域质量/RSS/P99、长期故障与长稳、
完整production profile保持开放，execution_ready=false。
