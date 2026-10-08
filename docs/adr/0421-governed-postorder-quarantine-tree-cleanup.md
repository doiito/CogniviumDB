# ADR-0421：隔离树先校验、后序逐成员治理清理

- 日期：2026-10-09
- 状态：Accepted / 单树及实际Local删除分支已实现、专项/消费者通过；后续根owner见ADR-0422，后台公平/控制仍开放
- 前置：ADR-0398扁平清理、ADR-0399年龄、ADR-0420累计目录窗口

## 范围和实施顺序

设计输入时Local旧sweep用checked_tree_bytes递归计数后，以一个metadata操作包住remove_dir_all。
原合法目录树不能缩减成仅扁平目录。本次先在resource-governor实现可复用
TreeCleanup，再真实接入旧sweep的删除分支，消除该分支递归删除/先行递归计数。
先提交本设计，再实现，最后L1/L2专项。根目录Vec/sort及无窗口枚举仍开放，
不能将树有界能力记为整个quarantine purge有界；后续单owner根游标须另行接线。

## 状态、预算、内存与身份

TreeCleanup::new纯规划准入：校验明确非根目录、非空父路径、4096字节/NUL、
最大成员1..=65536和可选单组件marker；在复制path或Vec分配前向原SharedMemoryBudget
预留控制/path工作区及maximum_entries+1个Node。Local保持原4097成员上限，不提高cap。
节点路径另在join/持有前从同一原父token增长；只保留一层GovernedDirectory和一项
pending batch，不保留各层FD或递归栈。内存是显式所有权估算，不宣称allocator RSS。

节点记录真实dev/inode/type、文件length和父索引。广度优先枚举，读取、entry metadata、
目录打开、跳过非目录节点均作为有界work step。全部成员及checked总字节验证完成后
才能删除；未知特殊类型、symlink、过量、超长路径、I/O/内存拒绝在校验阶段零删除。
校验中错误封闭游标，重新创建清理器才可重扫；不跳过部分ReadDir进度。

advance接收原ResourceBudget、DeviceIoGovernor及IoContext，不创建新账户或deadline。
每次next尝试先扣candidate，EOF收费；其他单步先扣一项。没有额外payload读取。
最多只有有界常量metadata调用的单步，unlink/rmdir各独立治理，所有操作用原绝对
期限与更严格外层I/O作用域。零candidate或过期在任何FS前拒绝；额度用尽返回未完成。
句柄跨窗口复用须遵守原captured scope；不能在旧scope sealed后换账户绕过拒绝。

复用目录窗口需新增open_for_window：只把当前窗口deadline用于打开，不给生命周期
reader延长/遗忘已有句柄deadline；后续next仍传当次原预算。现有open_with_deadline的
整个句柄期限语义不变。只保留base governor时按当前合法TLS作用域读取；显式capture
的reader仍保留原账户，不允许重绑定。该能力不授予目录写锁或沙箱权限。

## 删除、同步和中断

节点逆广度序确保子孙先于祖先。每个文件先fresh nofollow metadata核对身份/length，
再单独unlink。每个子目录核对身份、nofollow打开/fsync后单独rmdir；所有目标必须
仍是校验过的真实类型。删除缺失节点仅作为已缺失推进，不虚报其新removed bytes。
调用方持有namespace与generation exclusive，未合作恶意文件系统并发不是本工具沙箱。

根marker（Local MANIFEST.json）推迟到所有其他成员清理完并fsync根目录后删除，
随后再次fsync根、rmdir根、fsync父。marker缺失允许处理已中断或损坏隔离内容；不解析
payload/Manifest，不将内容存在性当逻辑Ready证明。子目录全部先于根marker完成。

删除实际成功后、事件callback或metadata迟到裁决前更新节点done/累计完成计数。
这样Error/panic后的同owner续跑不会重复计数；rmdir成功但父sync失败保留ParentSync
状态。完成收据只能在真实父sync后返回；partial removed不能冒充整个generation purge。
进程重启后以剩余树重新校验并恢复，已删除字节不重新虚报；无持久计数sidecar或新格式。

## Local真实接线与后续边界

旧sweep继续年龄/名字排序和limit、未知年龄保留及两类exclusive保护。本次从其
删除分支移除递归计数和remove_dir_all，改为TreeCleanup使用原load parent，根Manifest
最后删除；一轮sweep创建一个累计预算，所有选中树共享绝对期限，不能逐树刷新。
期限取原设备default_wait及更严格原scope。该局部预算不是公开控制面的完整预算合同。
单树work上界按8*(maximum_entries+1)+24规划，覆盖目录open/EOF与后序同步单步，
最多原limit棵，拒绝溢出。

第一版局部scope失败返回原错误、允许留下自身债务；新owner可重新校验剩余树，
原年龄名称不变。根候选的全量收集仍未收费/限步，旧quarantine moved_bytes中的
递归fallback仍开放；这两个问题不能通过单树测试宣布消失。

## 验证

L1：合法嵌套/多批、深层symlink与超限零删除、预算一项续跑和零/过期拒绝、
祖先memory准入与最终归零、每unlink单独收费、根marker最后、各阶段Error/panic
以及root removed但父sync失败后续跑；身份变化/长度变化失败关闭。
L2：共通directory_io/tree_cleanup及原flat cleanup；Local quarantine年龄/limit/
只读/符号链接、嵌套实际sweep、成员中断的新owner恢复及直接保护消费者。
strict在功能收敛后执行，原交叉在接线验收补齐；不跑workspace/production/全SDK/E2E。
Rust1.98.1、GCC14.2.0/原musl链、默认并发、jobs2、持久TMPDIR及8GiB保护不变。
物理HDD/真实断电、双原生、配对性能/长稳与最终L3/N仍为硬门禁，execution_ready=false。

## 调度域/显式账户反例后的细化（实现修复前）

ee87e38b真实反例在17:58:15 UTC退出101：已经完整校验、reader释放后，传入另一套
独立DeviceIoGovernor仍实际删除1个成员/5字节。不是编译失败，原失败必须保留。
TreeCleanup须在首次有效advance保留原governor handle；以后先校验shares_domain及
显式账户绑定相同，再做任何candidate/metadata操作，不能仅依赖仍在的ReadDir owner。
共通I/O内核只增加crate-private绑定比较，None/None一致，Some须shares_account。
不同域/显式绑定拒绝零I/O/零candidate，原owner仍可继续。保存base句柄时依原合法TLS
窗口计量，保存captured句柄时保留原账户，sealed后即使reader已释放也不能换回base绕过。
此字段是原预付控制结构的一部分，不创建observer、scope或新的设备域/无限预算。

补充真实进程门禁：MemberRemoved第65次、MarkerRemoved、RootRemoved三个边界，
各执行独立Exit/SIGTERM/SIGKILL，共9场；用testkit ChildGuard、30秒原有等待与
真实signal/wait回收。父复核剩余成员/marker、实际重开sweep、外部generation哨兵
和费用归零；已rmdir的场景不虚报新purged/bytes。此项不是物理断电或根候选恢复完成。

## 实际实现与验收

1f301019/9aad89ea先行设计、693558fc实现；真实调度域反例ee87e38b失败后，
8e288203先补绑定设计，再f8b5d264修复。db2cbc3b受影响19项（含9场真实进程
中断）、all-feature strict/static/原cross通过。cdb1906b仅新增目录打开窗口期限
合同，2项及原实际Local只读1项补缺通过，三组件default strict通过。
夹具/真实反例/格式首失败及分段源码、归档纠正记录见
[逐成员清理证据](../QUARANTINE_TREE_CLEANUP_VERIFICATION.md)。
本候选未执行L3/N；后续根owner/有限候选及真实旧入口替换见
[ADR-0422证据](../QUARANTINE_ROOT_SWEEP_VERIFICATION.md)。旧moved_bytes递归
fallback、后台公平/grace及全产品认证仍开放，不宣称全局有界。
