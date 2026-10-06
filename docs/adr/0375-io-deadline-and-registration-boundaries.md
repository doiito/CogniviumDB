# ADR 0375：I/O deadline与队列登记边界

- 状态：Partial；旧实现反例、修复后组件和30轮并发回归通过，完整组合门禁失败未关闭
- 日期：2026-10-06
- 关联：ADR-0164、0370、0374

## 发现

源码`578ca85e`真实Engine/HTTP/33窗口通过后，workspace在08:38:50 UTC退出101：
resource-governor 40项通过、2项失败、3项忽略。两项失败是出队ticket/工作负载次序的1与2不一致，
不是队列容量错误。独立全组件重检42项通过不抵消这次失败。

1. 公平轮转测试为每个入队项分别调用Deadline::after(1s)，并假设全部期限处于默认5ms窗口。
   线程被抢占后该前提可能不成立，最早deadline优先可合法改变原纯公平顺序。
2. 实际准入在获取queue mutex前先调用原子begin_queue。snapshot中的queued包括“已预留队列名额、
   尚未登记waiter/index”的请求；测试观察queued=2就释放held permit，不能证明紧急请求已可被选择。
3. 另一个独立生产边界：Deadline排序将unbounded视为最大值，但expires_within(unbounded, unbounded, slack)
   返回false。调度器全部队首无期限时会没有eligible候选并触发expect。先用纯比较和真实Scheduler反例验证，
   不能因为现有默认请求均有限期限就忽略公共类型允许的边界。

## 设计

- 共通Deadline的闭区间比较遵守自反性：finite/finite和finite/unbounded保持现有语义；
  unbounded/finite仍为false（即使slack=Duration::MAX）；unbounded/unbounded为true。
  不改remaining/check、默认期限、slack、权重、容量、取消、FIFO或deadline policy；
  unbounded仍不得替代业务请求或后台job应有的期限。
- Scheduler不新增特殊队列或临时分配，直接复用修复后的共通比较。验证全部unbounded的公平轮转/FIFO、
  finite优先及混合队列清空后unbounded继续可选；缺陷反例必须先在原实现失败。
- common精确时间窗口测试只取一个Instant构造各绝对时间，公平性测试只创建一个原1s deadline供所有项复制。
  期限优先和真实超时测试继续独立保留，不增大生产或测试请求期限来掩盖错误。
- 从io.rs抽出io/tests.rs。测试共用有界“已登记且未admitted的workload”检查，在真实queue mutex下观察waiters；
  仍使用原default_wait_millis作为夹具等待上限，不把snapshot计数当登记屏障。
- 新确定性并发证明持有queue mutex时请求可以先增加queued而waiters为空；解锁后必须登记、随后正常准入，
  最终资源归零。保留1ms真实超时、紧急请求先行/promotion计数、FIFO、容量、锁中毒和并发压力原断言。

## 验证顺序与边界

先提交本设计；新增比较及Scheduler反例并记录失败，再实现比较修复、测试提取及登记屏障。
common/resource-governor全组件、至少30轮默认并发调度回归、格式/架构/文档、strict Clippy和固定GCC ARM64交叉；
随后在新源码重跑完整workspace/production/SDK/ABI/E2E。新硬件/物理HDD/长稳证据独立取得，交叉不是原生执行。
本项不关闭ADR-0361重复时延失败，不以隔离组件通过替代完整组合。所有测试目录位于持久盘。
