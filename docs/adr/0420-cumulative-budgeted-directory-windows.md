# ADR-0420：原累计预算下的有界目录窗口

- 日期：2026-10-09
- 状态：cf435c61先行设计，03d12110共通枚举实现/直接消费者44项及strict/静态通过；物理purge未闭环
- 前置：ADR-0397/0398目录治理、ADR-0399转换年龄、ADR-0419全局债务续跑

实际首runner选择器失败、同源码原成功构建复用、专项和未执行门禁见
[目录窗口验证](../DIRECTORY_WINDOW_VERIFICATION.md)。不是Local/Engine purge完成。

## 原需求与实测代码缺口

原方案9.6恢复、25章后台维护及HDD设计13.1/13.5/17章要求恢复与目录工作有界，
同设备共享调度，引用解除后异步物理清理，不以递归删除冒充原子事务。
设计输入时LocalArtifactStore::sweep_quarantine仍全目录Vec/sort，checked_tree_bytes递归扫描，
remove_dir_all用一次metadata准入覆盖多次删除。它们均未被ADR-0419解决。

共通GovernedDirectory虽每批最多64项并持有原父费用，但调用方不能传入剩余
检查条数或ResourceBudget，且没有显式绝对deadline入口。只用原批次接口会在
窗口剩余不足64时多读；先读取后扣预算会先推进底层游标，再发现额度不足。

## 计划顺序与范围

1. 本次先完成共通有界枚举的细节设计、实现和原消费者回归。无生产格式变化。
2. 后续先设计Local单owner清理状态机：原父费保留的根游标、有限候选、generation
   exclusive保护、嵌套树校验与后序逐成员删除；把枚举、校验、删除、同步全部纳入
   同一窗口累计账户。不得只替换根collect而保留无预算递归purge。
3. 在清理状态机设计中解决原年龄/名字排序与公平续跑、busy/未知年龄保留、父目录
   identity重验、中断后收据、grace策略及窗口释放保护。保留合法嵌套树语义；不能
   为复用扁平helper而缩减原合同，也不能在背景worker中擅自启用零grace。
4. 接入实际Engine请求和维护，验证进程中断恢复、直接消费者、严格检查与固定交叉链。
   稳定组合做L3；真实HDD、双原生和性能/长稳N独立保留。

后续状态机不是本受测候选已有实现，不能把本次共通组件通过记成Local/Engine
bounded purge通过。后续ADR-0421已实现单树及实际删除分支，见
[清理证据](../QUARANTINE_TREE_CLEANUP_VERIFICATION.md)；根候选及背景接线仍开放。

## 共通接口细节

保留open/next_batch及所有既有消费者合同，新增open_with_deadline和
next_batch_with_budget(maximum_entries, &mut ResourceBudget)。max为1..=64；
该接口不克隆预算、不创建新根、不刷新原deadline，返回仍为带不可分离父费的批次。

显式open在任何内存/metadata前检查deadline；句柄保留此绝对期限，后续调用即便
给更晚窗口期限也取两者较早值。无显式期限的既有open仍允许生命周期owner跨有限
窗口持有reader，每次调用受当次原ResourceBudget及更严格外层I/O作用域约束。

每次实际ReadDir::next尝试前消耗一个candidate，包括首次EOF探测；返回条目数
和候选消耗不混同。最多尝试min(maximum_entries, remaining_candidates)次，
不为判断是否还有条目做未收费lookahead。正好满窗口时可能尚未证明EOF，下次
有效窗口完成EOF探测；已知EOF不再读、不再扣candidate或metadata。

零candidate、非法max和调用前已过期，必须零目录推进、零metadata；调用方可在
没有发生读取的拒绝后给新的有效窗口继续同一个reader。已存句柄期限不能因此延长。
一旦执行阶段失败，游标fenced：可能已有部分entry被消费，禁止重试跳过它们并宣称
完整扫描。内存/metadata拒绝亦保留现有保守fence，不伪造部分成功批次。

每项含名字分配和file_type查询；读取前预留原64项batch工作区，名字255字节、
路径4096字节及原句柄收费保持。每项检查原绝对期限；metadata admission等待
同期限，迟到完成按原I/O工具记账并拒绝成功。单批准入不是精确syscall计数，
candidate也不是payload字节；此接口没有payload读取或删除授权。

## 验证与调度

L1：1/7/64条窗口、多窗口130项完整覆盖、已知EOF零二次收费、零预算和非法max
零推进、候选耗尽后新窗口续跑、过期拒绝、句柄期限不可延长、原祖先收费与释放。
原作用域耗尽仍fence，不能出scope后绕过；不以串行或增大deadline换绿。

本单元完成L2：共通directory_io/directory_cleanup，加直接消费者artifact staging
与external-sort目录/清理单元；新增接口尚未接入purge时明确不计Engine验收。
按实际inventory选测试；优先同feature/profile一次构建，执行前冻结HEAD/源码/文档，
保存实际程序、命令、通过/失败/忽略与终态。Rust1.98.1、GCC14.2.0、jobs2、
持久TMPDIR和8GiB容量保护保持。共通strict在收敛时执行，交叉随实际接入验收。

纯设计/调度文档仅L0，不为其重复workspace/production/全SDK或多配置E2E。
未执行门禁保持开放；不得修改旧收据、候选期限、默认并发或原命名样本数。
