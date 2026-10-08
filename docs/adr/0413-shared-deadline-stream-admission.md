# ADR-0413：共通同步流的绝对deadline准入

- 日期：2026-10-08
- 状态：3510499f先行设计后实现；b0c679d6模块/直接消费者217通过、10忽略及strict，未接入逻辑回收
- 基线：e0206007；不修改原产品deadline、设备wait上限和命名门禁

## 当前证据与边界

主线ab409263的integration-0411/software.94hY3NWU已通过真实handle7291
确认2026-10-08 11:49:29 UTC终态101。失败为RecoveryPack namespace的
inventory_is_streaming_gap_safe_quantized_and_retryable在成功路径遇到
IO_ADMISSION_TIMEOUT，原夹具default_wait_millis=1，尚未证明其根因。
fmt/architecture/formal/gate-tools/strict及workspace build通过；workspace
未通过，后续production/SDK/E2E没有执行。源码、runner和失败程序身份已
核实，保留全部日志，不重启整链、不放宽该1毫秒期限、不挑绿关闭失败。

## 设计

在resource-governor的共通stream_io增加显式deadline的reader构造和metadata
操作入口；既有默认入口行为不变。deadline存储为调用者同一个绝对时间点，
每次read/seek/metadata不重置。准入取调用者deadline与现有设备单次wait上限
的较小者；现有governor.acquire继续叠加更紧的外层observer期限和累积预算。
不安装第二个scoped operation，不新建调度域、预算池或后台线程。

抽取独立私有deadline_io模块复用准入、前后检查和错误映射；测试另设模块。
显式deadline调用在进入inner操作、EINTR重试及返回成功前核对调用者期限与
既有outer observer。同步系统调用不能强制中断：实际完成后仍结算真实字节
和permit，再拒绝迟到成功。失败或unwind释放permit，不能泄漏队列/预算。
原无deadline流不额外增加运行时钟/observer检查，以免改变所有消费者行为。

## 验证与后续

L1覆盖已过期零inner调用、多个分片不刷新deadline、EINTR持续重试受限、
迟到read/seek/metadata真实结算后拒绝、reader保留原bounded分片、外层更紧
deadline/byte/metadata cap、错误/unwind释放及默认reader行为。使用内存spy，
期限失败由显式到期协议触发，不测文件系统吞吐、不以串行代替默认并发。
共通工具完成后执行resource-governor一次模块回归和strict，随后按0412接入
真实Manifest/目录claim及Engine原子批；工具通过不代表这些消费者已经实现。
上述主线失败须另行精确复现/诊断，其原失败和未执行L3/N保持开放。

实际终态及首次构建失败见[验证记录](../SHARED_DEADLINE_STREAM_VERIFICATION.md)。
