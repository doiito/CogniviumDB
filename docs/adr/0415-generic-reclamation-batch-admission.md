# ADR-0415：generic回收整批准入与提交后收据细化

- 日期：2026-10-08
- 状态：Accepted / 整批准入已实现及功能专项通过；部分Stage3故障矩阵和完整生产认证仍开放
- 基线：已接入最新回归调度规则的retention-runtime-spi分支
- 范围：ADR-0412 Stage2/3，不以此替代公开控制面及完整生产认证

## Catalog与有界集合

新增借用式selected binding visitor，只查原请求最多256个有序generation，
不复制历史或provider config。Retention现有终态preflight仍验证全部请求；
Index补充canonical readonly preflight，拒绝重复、逆序、零generation、错误
commit、非Retired或live membership不一致；允许既有策略的空集合。
Index实际reclaim与preflight复用同一Retired成员验证，避免规则漂移。
借用visitor持Catalog读锁，不允许FS或重入；Engine收集完成后释放state/Catalog。

新增artifact_reclamation模块。身份Vec、claim Vec、固定控制、lookup key及
identity字符串从LocalArtifactStore的实际load memory账户预付；公开的固定
reservation入口只返回RAII费用所有权，不暴露池或新建同名子池。两Vec一次
fallible exact capacity准入，复核容量，持费直到集合及全部claim释放。每项
digest只允许原blake3/64位规范身份，费用按实际index id及固定digest上界计。
不把此局部集合预算声明为既有Index策略的全历史选择已经有界化。

## 一次期限与资源账户

现有generic同步入口没有显式请求ResourceBudget；内部整批上限为实际请求
项数及每项原Manifest长度上限加EOF探针，不新增payload读取。整批采用既有
device default_wait_millis形成一次绝对deadline，不在每项重置。governor新增
共通write_operation_deadline入口，与当前真实observer的更紧deadline取min，
同时拒绝只读/已封存/冲突作用域。原outer累积data/metadata账户不替换或扩容。
所有Manifest claim共用此预算；无绑定成员也消耗candidate；在准备Storage后、
append WAL前再次检查同一deadline。后续公开请求预算须进一步收紧而非替换它。

## 接线及故障

generic Integration只对Retired/Failed/Index终态建立batch；非回收路径不新增
读取或准入。commit gate由原入口持有。先验证Catalog，再处理retained cache：
外部Arc存在时整批拒绝；仅本地唯一cache可以驱逐。cache锁在取得Manifest
claim前释放，真正跨Store/进程exclusive仍是物理权限，不能用Arc替代。
全部claim取得后才构造audit/outbox、prepare Storage、append WAL。任一失败
Drop全部claim和费用，WAL不确定或apply失败仅释放，按原规则fence/reopen。

仅当apply、Storage发布和runtime同步已知成功且ready时消费claim；同步/发布
失败释放claim并记物理pending，不移动可能仍需恢复的内容。隔离失败同样记
pending，保留真实逻辑提交，不报purged或freed空间。新claim无需重新加独占锁。
共通模块更新一次隔离/pending指标，并返回固定大小ArtifactReconcileReport。

原generic包装继续返回ManagedWriteResponse；Index专用内部包装返回response
与新物理report。Index finish只协调其他历史债务，fresh提交按commit_seq排除
刚处理的一组，避免本轮立刻二次隔离/重复pending；合并新report到公开响应。
replay不重新claim已Reclaimed项，允许原历史债务协调但不重复新提交收据。
现有Index策略eligible在生成WAL payload前排序，消除apply排序后payload不等
导致的提交后错误。保留保留数、commit-age、已知reader skip、幂等wire及grace。

## 验证与未关闭范围

L1先重跑现存独立escaped source真实失败反例，保持其零WAL/Storage/delivery/
Catalog/幂等、同key释放后重试和物理隔离断言；不改成宽泛错误或忽略。
新增第二个真实绑定忙/身份漂移时首claim释放、父费用不足零FS、candidate/
I/O/deadline、只读scope、WAL不确定、隔离失败pending和精确Index收据。
功能闭环后一次Catalog、Artifact及Engine直接消费者L2/严格检查；固定cross
在稳定功能节点，稳定主线批次再L3，不为中间补丁重跑全产品。
全局债务的有界恢复/遍历、现有Index策略全历史预算、公开Retention HTTP/SDK/
MCP、Ready-before-WAL及双原生/HDD/性能/安全/长稳认证仍独立开放。

## Stage3补充的真实组合合同

ef73e544首轮专项/模块及选中消费者已通过，详细证据随后独立登记；不能把
Failed的真实Manifest夹具当作健康Active Retention分页运行时。补充验证须
复用既有真实四表build factory，连续发布/激活三代，实际两个Retired加一
个健康Active，在第二Retired独立source忙时整批零提交；释放后相同key回收，
Active仍查询正确，checkpoint/reopen/backup/restore只保留真正live绑定。

原Storage.publish存在可选post-WAL freeze失败但返回逻辑success的路径；
健康判断不能只取Engine的atomic ready旗标，还须纳入Storage/WAL健康，复用
Database.is_ready共通判定。用真实publication fault注入检验Index公开响应
仍记录已提交head、零quarantined bytes和精确pending，不立刻二次协调刚提交
集合，不重复指标。若反例失败先保留，再修复；不提高deadline/cap或移除断言。

后续只执行新增/受影响反例及首轮遗漏的通用写入口消费者，再取得本功能
稳定节点的固定ARM64 cross。首轮未受影响模块证据继续绑定ef73e544；不将
不同源码的局部结果声称为新HEAD完整workspace或全产品L3/N通过。

实际ef73e544首轮289通过/9忽略及五包strict；55d277bd健康Retired1项通过但
真实Storage fence1项失败，35f9ae69修复后51项专项/补缺、Root strict及固定
ARM64 cross通过。各原编译/测试失败保留，详见[验证记录](../RECLAMATION_BATCH_ADMISSION_VERIFICATION.md)。
