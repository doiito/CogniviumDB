# ADR 0372：混合种子饱和时的图检索证明

- 状态：Implemented；增强末态清单后的真实模型33窗口、普通回归和持久投影通过，合入后组合待完成
- 日期：2026-10-06
- 关联：ADR-0354、0368、0371

## 反例及语义边界

源码`1037e4c4`修复全文归并内存准入后，33窗口真实模型测试在图查询证明处失败。
仅增加有界诊断的`5362d2ee`保留全部原查询/断言，并于05:19:38 UTC复现：
head=728、期望/trace/runtime图generation均为2、operator=`CsrCscGraphExpand`、
adjacency visits=96、expanded=0、text/vector/sparse candidates=1/32/32、sparse generation=2。
日志`target/verification/adr-0371/graph-diagnostic.log`，现场`tmp/.tmpyLZJF3`保留。

生产图遍历先把输入seed加入visited，返回的是尚未访问的邻接Claim；向量、全文、稀疏先融合再选seed。
因此新增通道可能把全部可达Claim提前纳入seed，合法遍历仍产生真实访问，但没有新增候选或graph_proximity。
诊断与该情况一致；仅有候选数量相同不能证明集合相同，也不能据此直接删除expanded/channel断言。
不得改生产排名、图遍历、候选上限、查询文本或模型来迎合验收；只有额外完整性证明成立时才接受零新增。

## 计划与模块设计

1. 将Claim图证明从综合`indexes/oracle.rs`拆到独立`indexes/graph_oracle.rs`。
   generation、runtime watermark、strict/无降级、CSR/CSC算子及非零adjacency visits始终必需。
2. 正常有新增候选路径保留原有严格要求：expanded>0，而且非目标Claim上实际存在graph_proximity；
   前七槽的非空图扩展验收不得减少。expanded=0但伪造graph通道的矛盾响应必须拒绝。
3. 零新增路径增加`SaturatedGraphProof`，不是“有稀疏就允许为空”的特例。
   从可信请求/BusinessWitness传入tenant，不从待验证响应反推授权域。检查所有fact同tenant、唯一ID、
   非空、固定snapshot、未截断且没有降级；不允许“候选数量等于结果数量”替代集合证明。
4. 通过公开Database typed query在相同head/valid-time下读取该tenant的可见可检索Claim ID集合，
   与响应facts严格比对。查询过滤语义必须与retrieval eligibility一致，不能把历史/撤销/未来Claim混入。
   如果现有公共query不能表达相同语义，停止采用此证明并补齐设计，不能借用Engine私有状态。
5. 证明查询继承不可变WorkloadPlan的扫描、输出、deadline预算；最多保留有界ID集合。
   只有返回量严格小于查询上限、没有截断/降级、snapshot未漂移且集合完全相等才能接受饱和。
   触达上限、预算不足、少一项、多一项、重复、跨tenant或无法证明完整性一律失败关闭。
   对大历史不执行无界全库扫描，也不增加操作配额；超出可证明范围时仍须证明真实非空扩展。
6. 证明配置复用计划绑定与恢复重绑定入口；当前检索、GraphRAG、旧基座、重开及backup/restore都使用
   同一个验证器。新增内部证明须纳入生产窗口的确定性摘要，不修改无稀疏既有Core authority/golden。
   保持一次检索一次原生推理的计数合同，额外typed证明查询不得重新调用模型。

所有文件小于3,000行。此改动只完善验收证明，不增加公共API、配置或磁盘格式，也不把图访问次数当HDD物理I/O。
完整profile的execution_ready仍为false，新增证明不关闭retention、故障、容量、credential或长稳门禁。

## 验证设计与推进顺序

1. 使用真实Database与公开查询建立小型同tenant共享端点图，构建/激活CSR/CSC generation；
   用能命中全部端点关联Claim的exact-entity输入复现饱和，不伪造Provider或要求离线模型才能测纯图证明。
2. 独立证明seed子集时仍得到非零graph_proximity；全seed时必须同时满足完整权威集合与非零真实访问。
   保留旧oracle在合法饱和响应上的失败，作为修改前反例。
3. 逐项负例：少/多/重复ID、错误tenant/head/generation/operator、零访问、伪通道、truncated、degradation、
   权威查询达到上限或失败、claim eligibility不同；全部应拒绝，不以数量对拍放行。
4. 默认并发soak回归保留原七槽21个提交前缀、29窗口与所有旧断言；重跑真实模型全部33窗口、
   旧/新witness、八槽generation、三个提交前缀、FullArtifact及重开/backup/restore。
5. 新源码重跑strict Clippy、格式/架构/正式文档、固定GCC ARM64交叉及ADR-0371持久投影门禁。
   合入后才做完整workspace、production、SDK/C ABI与三组E2E；主线当前活跃验收源码保持冻结。

实现`4494515e`的[验证记录](../SATURATED_GRAPH_PROOF_VERIFICATION.md)单独跟踪专项与完整门禁；
局部证明通过不等于第八槽或全产品验收完成。

## 实施前语义核对与细化

公开retrieval、typed Claim扫描及authority fallback均调用`Claim::visible_at(snapshot, valid_time)`，
它同时约束system/valid半开区间及Verified/Contested状态。因此公开固定快照的无predicate Claim ID查询
可以表达同一可检索全集；不需要新查询语法或Engine私有访问。证明使用`EXPLAIN ANALYZE`取得扫描收据，
成功响应须无降级、实际扫描不越预算、结果严格少于LIMIT，并逐个核对ID，不能只比较count。

常规查询与证明查询共用小型`QueryBudget`模块，由WorkloadPlan绑定；valid-time保持既有1，
scan/join/output/deadline不增额。索引expectation的计划绑定同时绑定graph预算，重开/恢复复用同一入口。
验证器从调用方取得可信tenant，以expectation watermark约束响应及前后runtime head，验证每个fact的
tenant/可见性/唯一性。旧基座tenant和目标Claim身份来自计划锚，不再由响应首项反推。

只有零新增且完整证明成功才返回不可由外部构造的`SaturatedGraphProof`，保存版本化确定性摘要及基数；
摘要绑定tenant/head/valid-time/generation/访问次数/预算及排序ID，计入当前、图、旧基座和restore窗口oracle。
非饱和路径不产生此额外摘要，保留既有非空扩展断言与Core digest。独立单元负例还覆盖无计划绑定、
runtime watermark漂移、valid-time漂移、同基数不同集合以及结果重排摘要不变。

## 首轮通过后的验收完整性复查

`4494515e`真实模型33窗口已通过（192.26秒），完整soak/all-features也通过（47项/2忽略，219.74秒）。
现有累计expectation由实际发现的active目录条目构造；逐槽执行和这些条目通过，不足以独立拒绝
“某个先前槽位在后续操作后消失”的末态。因此在合入前增加测试层固定八槽清单，不修改生产代码：

- 第32/33窗口、原库重开、backup restore和三个提交前缀恢复后，逐个要求八个设计指定ID有且仅有一个
  active generation 2，provider及artifact存在性符合该槽合同；期望全集不能从待校验目录反推。
- 每个active条目必须出现在同次Full verify的scrub结果中；持久槽要求FullArtifact，驻留槽要求Structural。
  稀疏的base 725/head 728或748及四文件检查保留；不把metadata/trace当物理读取证据。
- 利用真实目录记录派生缺失、重复、错误generation/provider/ID/state等负例，证明清单不是空集合也通过的检查。
  复用同一小型测试helper，不复制新业务执行器或推理Provider；新源码重新显式跑完整33窗口。

首轮通过记录保留；先行设计`3f154409`后的实现`5881d204`已通过真实目录/收据负例2项和增强后的显式
真实模型33窗口（185.69秒），八槽固定清单在所有指定末态均通过；新源码完整普通回归49项通过/2忽略（193.22秒），
production-profile默认四类20k与双10k并发持久投影通过（47.54秒）。合入后的完整组合与非功能验收另行跟踪。
