# ADR-0242：受管副本只读验证的系统调用级零写入门禁

- 状态：Partial（clean、缺失和符号链接root锁的受管副本verify已通过本机独立进程系统调用门禁）
- 日期：2026-09-22
- 关联：ADR-0238、0239、0240、0241

## 1. 证明边界

受管副本`verify`在真实独立进程中以`ReadOnlyReplica`打开、完整校验并退出。仅比较文件摘要
无法发现“先写后恢复”或对外部路径的写尝试；仅检查Rust只读分支也不能覆盖底层库和未来系统调用。
因此增加Linux opt-in进程门禁，在本机持久卷构造真实backup→seed候选，对被测进程及全部子线程
执行`strace -ff -yy -e trace=all`。trace输出在候选根之外，候选根在调用前后递归记录成员、类型、
权限、长度和内容摘要。测试只接受标准输出/错误上的报告字节；候选及其他文件的写尝试失败。

## 2. 判定与可复用性

独立的纯解析器逐行检查所有线程trace：

1. `open/openat/openat2`如含写、创建、截断、追加或临时文件标志即拒绝；`creat`恒拒绝。
2. `write/pwrite/writev/pwritev`仅允许fd 1/2；`sendfile/copy_file_range/splice/tee/vmsplice`、
   截断、分配、同步、目录或文件命名空间/权限/时间/xattr变更恒拒绝。
3. `io_uring_setup/enter/register`在本门禁中拒绝；写共享文件映射、候选fd上的`ioctl`也拒绝。
   未知可变文件系统入口须加入分类器和回归样例，不能因trace为空而自动通过。
4. trace文件必须存在且可解析，子进程退出成功并返回预期head；完整目录树快照必须一致。
   `strace`缺失或`ptrace`被禁时测试失败，不静默跳过。

解析器以合成写事件作反例测试，真实测试显式`--ignored`运行以避免普通CI环境缺少ptrace。
测试fixture位于仓库`target-test-data`所处持久卷，不使用`/tmp`作为被测数据库。该门禁证明
这一受管副本验证入口的零写入，不推导整个repair workspace或所有失败路径已认证。

## 3. 独立验证锁模式

首轮系统调用跟踪发现原`replica-admin verify`复用在线服务reader，打开
`REPLICA-SERVICE-LOCK`时使用`O_RDWR|O_CREAT`并写入PID。在线服务仍需独占该锁；一次性只读
验证改用现有`REPLICA-LOCK`的只读fd和共享锁，且在整个Engine验证期间持有。安装/回收的
独占root锁因此不能与该次验证交错；服务reader仍沿用原独占服务锁，二者不混淆。
共享锁缺失、符号链接、身份变化或被独占占用时失败关闭，不创建或修复锁文件。
Engine暴露专用只读验证打开入口，CLI仅在`verify`子命令使用它。原在线打开入口不改变。
专用入口把打开期间已完成的`Database::verify()`报告直接返回给CLI，不再在同一请求内第二次
全量校验；head仍与generation receiver精确比较，物理Manifest绑定仍必须通过。

## 4. 扩展门禁

后续用同一解析器覆盖repair真实语义适配器的clean、损坏WAL尾部、旧segment、orphan、
缺失/损坏索引和异常退出，并与失败后的目录树对拍结合。x86-64和ARM64均需原生运行；物理HDD
的cold/warm性能门禁独立进行。trace自身的性能开销不用于生产延迟裁决。

## 5. 当前证据

本机持久卷上的V2 backup→seed→独立`verify`，以及缺失/符号链接root锁的失败分支，已用所有线程的
全系统调用trace及前后目录树
成员/权限/长度/内容摘要对拍通过。第一轮门禁实际捕获了服务reader以`O_RDWR|O_CREAT`
打开服务锁的问题；专用验证reader改用现有root锁的只读共享租约后通过。纯解析器反例测试、
root共享锁并发/缺失/符号链接测试及原replica-admin进程E2E均通过。CLI现在直接返回打开时的
`VerificationReport`，消除同一请求中第二次`Database::verify()`完整扫描。该结果只认证上述
三个CLI场景；repair workspace、WAL/索引损坏及其他失败分支尚未取得同等级证据。
