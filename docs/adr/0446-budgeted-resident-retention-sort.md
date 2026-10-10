# ADR-0446：有界驻留排序消除小输入的外排同步

- 日期：2026-10-10
- 状态：已实现，算法/原生组合通过；该轮HTTP两项失败保留，后续0447三项HTTP通过，L3/N待验
- 基线：a06b733c；不关闭ADR-0445的7项默认并发失败

## 证据与目标

0445默认并发失败集中于构建/最终打开期限；不能仅凭I/O pressure猜测根因。
本机同实际c74422f5 Engine程序的精确runtime用例，经批准strace实际执行通过
（3.85秒），225次fsync/fdatasync累计3.189843秒，其中projection-scratch
33次、0.507213秒。目录为`target/verification/adr-0446.diagnostic.gT84zLQQ/approved`；
首次sandbox ptrace拒绝终态1另行保留，不计产品失败或通过。

该用例目前四张小表也分别建立durable owner工作区、写run、sync和完整回读。
这是确定可避免的工作，不代表225次都可删除，更不证明并发超时全部由它造成。
优化对象为**原计划已能容纳完整输入的一次run**，不是取消任何持久字节同步。

## 计划与模块

1. 共通`external-sort/buffer.rs`抽取精确source shape/容量验证、原source ordinal
   排序和duplicate规则。ExternalSorter与新增ResidentSorter共享同一内核，不
   复制语义；既有外排构造器/transform及默认消费者仍走原耐久路径。
2. 新`external-sort/resident.rs`提供显式驻留排序。只接受重建验证后的SortPlan
   `initial_runs <= 1`（包括空输入）；超出在接收源之前拒绝。完整codec admission
   仍校验，不因驻留模式接受未知codec或伪造计划。
3. 不新增大池、不扩大run_memory/rows；仍预留原admission.main_memory_bytes，
   每条实际capacity与累计shape均受相同验证。输出owner保留费用，借用record
   与Arc lease不复制整批；不允许错误后放宽限制或改用未经准入的内存回退。
4. Retention使用独立排序适配模块，根据冻结计划选择resident或原ExternalSorter。
   原输入仍实际scan一次，验证表类型、exact count/totals/maxima、duplicate，
   空源也必须scan，不能盲信profile。超过一run的输入仍走原外排并完整校验。
5. 常规table kernel、locator scratch、final data/tree、Manifest与FullArtifact
   最终重开/scrub不变。Resident数据只属于进程内重建工作，无磁盘产物，无
   需或声称跨进程恢复；进程故障后沿原固定source重新构建。

## 合同与可观测性

相同key排序和ordinal的KeepFirst/KeepLast，Identical冲突与Reject必须与原
路径一致。shape/内存/期限失败不生成制品，不能自动切换策略掩盖源漂移。
caller原绝对期限在push/finish、原source scan与table emission间共享。

驻留排序只暴露借用记录；Retention解码的当前记录费用仍在原table stage
包络内。不引入不受限的每cursor全批clone。排序输出最后lease释放才退款。
sort_io驻留路径为实际零sort I/O，不伪造runs_created/verified、codec encode
或file_sync。既有物理final写读仍正常记账，零sort I/O不等于零构建I/O。
不改持久格式、请求限制或服务端deadline；run-chain会自然记录真实sort I/O。

## 验证与证据失效范围

影响：external-sort记录接收/duplicate共通算法，新增驻留路径和Retention排序
适配；直接消费者包括原外排/transform、Retention table/generation与Engine
build/Ready/activate/rollback。未修改网络合同和SDK，不默认全客户端重跑。

L1：所有duplicate policy与旧外排逐条对拍、空输入、乱序/相同key source顺序、
重复冲突、少/多count、totals/maxima/capacity漂移、预算不足、过期deadline、
多run拒绝、未知codec/伪造admission、Arc最后owner退款与多次借用输出。
Retention小表/空表实际重扫、source变化拒绝、resident/external相同final字节
与FullArtifact scrub；大表继续多run及codec证据。先精确，再模块L2。

L2：external-sort全部单元/故障/transform及Retention-paged build/provider相关
消费者、root strict；原7失败精确诊断，稳定候选重新默认并发retention组合。
WAL/真实Exit/TERM/KILL保持原场景数，不能用单次隔离绿灯关闭组合。失败先
保留证据再补受影响，不在每个补丁后重启完整workspace/production。

性能：先同程序可重复计数与最终字节等价，系统调用观察区分sort/final/WAL；
正式30对A/B、真实HDD、双原生RSS/P99与生命周期L3/N仍按原门禁。共享虚拟
盘strace wall不作为正式提升百分比，不因局部sync减少宣布全部超时关闭。

文件保持3000行以内，先提交本设计再实施。

## 恢复夹具细化（先于调整）

13064c22精确11项通过；54bf5a43排序模块45通过，Retention114通过/2失败。
两项均断言单条输入也必须产生`.cognivium-sort-`债务；驻留路径实际不创建它。
不删除原外排恢复门禁：将同名metadata cutoff与原1秒到期合同扩展为两种
真实输入，驻留单条与不同tenant的两份关联四表。后者冻结rows-per-run=1，
强制实际multi-run；保持原逐cutoff、新账户恢复、已发布代保留、原账本封存、
费用归零及deadline不延长。两种分别要求sort债务为无/有，并都要求staging
债务及恢复。这是覆盖新算法分支，不是减小原fault样本或放宽产品限制。

## 当前交付

最终受测a51a92a7，342不同用例有正例证据（12新/330相关）；默认并发root
132通过/0失败/4忽略，包含99实际进程与60 WAL嵌套场景。相同完整用例
同步225→197、sort命名空间消失；不同时间段wall反而更慢，不宣称正式性能
加速。HTTP build原5秒超时及write 408仍未关闭。详见
[验证与同步尾延迟](../RETENTION_RESIDENT_SORT_VERIFICATION.md)，不得合主线/
发布；不删除历史失败或降低期限/cap/默认并发。
