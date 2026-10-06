# ADR 0369：Memory TTL 功能测试的确定性业务时钟

- 状态：Implemented；时钟2项、TTL11项及严格Clippy通过，完整组合回归进行中
- 日期：2026-10-06
- 关联：ADR-0103、0351；稀疏组合验收第二次完整回归

## 证据与原因

`b436d9e2`默认并发完整回归两次失败，第二次原分页/副本测试已通过，
Memory TTL两项在Working Memory创建前因`expiry <= now`被生产准入正确拒绝。
源码分别先计算`now + 5,000 ms`再耐久写四条，及`now + 500 ms`再耐久写两条；
设定的时间余量实际约束了夹具建立总时长，随后还以`yield_now`忙等到期。
这些测试要证明分页/租户/幂等/故障原子性，并不是要求所有并行写盘在0.5秒内完成的性能测试。
不能把一次重跑成功当成根因修复，也不能通过提高expiry余量或放宽产品deadline蒙混过关。

## 决策与模块

新增仅在`cfg(test)`存在的`engine/test_clock.rs`，为同步Engine单元测试提供线程局部、显式安装、
显式推进和RAII清理的业务时间。`engine::now_millis`只在单元测试构建中读取这个可选值；
普通库、daemon、集成/E2E、production构建继续直接读取SystemTime，不暴露环境变量或公共控制入口。
`Instant`及所有预算/deadline不变；校验、sync、锁、WAL、Storage和恢复仍执行真实代码。

Guard不能Send/Sync；一个线程只能存在一个Guard；推进不允许倒退，未安装时不允许推进。
其他测试线程和新线程不继承时间；并发TTL测试的两个worker必须各自显式安装相同业务时间，
保留真实线程、barrier、锁竞争和唯一tombstone/idempotency断言。
正常退出和panic都清除override，避免在线程池复用时污染下一测试。无需修改Database配置或格式。

仅将Memory TTL功能测试迁到固定业务时钟：先在未到期时间完成正式写入，再精确推进至expiry。
原有expiry间隔不增加；过去/等于现在的Working Memory创建仍拒绝，未来cutoff仍拒绝。
重开和备份恢复在同一显式时间下复核；不删除历史、租户、分页、WAL损坏和幂等断言。
其他性能测试、真实进程E2E、长稳和SLA不使用该时钟，不能以逻辑时间代替真实时间验收。

## 验证顺序

1. 先提交设计；实现隔离时钟并测试线程隔离、显式worker时刻、推进边界、重复安装拒绝、panic清理；
2. TTL专项全部执行，增加恰好到期时创建拒绝、head不变和未来cutoff拒绝的真实Database反例；
3. 原默认并发完整workspace、严格Clippy、固定GCC双架构编译、production、SDK/ABI/E2E；
4. 失败原日志保留，新源码和新日志独立绑定；未取得最终退出0不声称组合通过。

该变更不处理ADR-0361的重复时延失败，也不豁免物理HDD、真实长稳或原生ARM64门禁。
