# ADR 0370：推理会话池的状态化正确性测试

- 状态：Implemented；14项adapter、池8项×30轮及strict Clippy/ARM64交叉通过，完整组合待完成
- 日期：2026-10-06
- 关联：ADR-0293、0369

## 失败证据与计划

`133511fb`的完整workspace重检在2026-10-06 02:58:33 UTC退出101。
日志`target/verification/adr-0369/permission-workspace.log`中，推理adapter 8项通过，
`queue_cap_deadline_and_unwind_release_are_exact`因`waiter did not enter the queue`失败。
HTTP合同六项在允许loopback后已通过；本失败不是端口权限问题，也不是TTL业务时钟问题。

旧测试让子线程只等待30 ms，却让主线程通过反复snapshot捕捉短暂的queued=1，再检查队列满。
如果主线程恢复执行时等待者已经合法超时退出，queued已经归零；随后等待2秒也不能重见该状态。
这不能证明池没有排队，且把容量、期限和unwind三个不同合同耦合到宿主调度时间。

先分离可复用队列准入内核，再用稳定状态与完成后快照验证各合同；不增加30 ms或其他既有期限，
不改为串行全workspace、不忽略失败用例、不改生产Deadline/Condvar或导入虚拟生产时钟。

## 模块设计

1. 在现有泛型池内部抽出`enqueue_waiter`，原封保留检查顺序：队列满并累计拒绝、checked ticket递增、
   入队、peak更新。调用者仍在同一mutex临界区内执行；错误码、可重试标记、分配、FIFO及热快路不变。
2. 单元测试拆到`session_pool/tests.rs`，生产池不增加测试hook、observer、锁释放点或状态字段。
3. 队列容量测试先真实租出唯一session，在锁内用生产准入内核建立一个ticket，保持该合法稳定状态，
   再调用实际`acquire`验证队列满、拒绝计数和ticket序列不变；清理ticket并证明session可继续复用。
   该测试验证状态合同，不冒充真实线程时延；已有FIFO并发测试继续覆盖实际线程入队、唤醒和顺序。
4. 超时测试持有唯一session，在同一测试线程用原30 ms真实Deadline执行阻塞acquire；完成后检查
   `DEADLINE_EXCEEDED`、peak_queued=1、queued=0、deadline_rejections=1，释放lease后重新租用成功。
   另以子线程完成后才观察的回归验证证明，不需要捕捉短暂queued=1也能证明真实排队和撤销。
5. unwind独立测试验证lease Drop归还及后续复用。补充已过期请求零入队与ticket溢出all-or-error负例。

所有生产及测试文件保持低于3,000行；状态抽取不改变配置、格式、公共API、真实推理或内存配额。
30 ms测试不宣称返回延迟SLA；重复时延、原生推理取消及目标机器吞吐仍由独立非功能门禁约束。

## 验证顺序

保留失败日志；先默认并发执行完整adapter单元测试，再对新池测试重复30轮，并验证格式、架构、
正式文档、strict Clippy和固定GCC ARM64交叉。之后冻结新源码，重跑完整workspace、production、
SDK/C ABI及三组E2E，不能把`133511fb`或第八槽独立分支成绩转记为新组合通过。
真实模型第八槽目前在另一worktree验收；本修改不改变其正在运行的源码。
