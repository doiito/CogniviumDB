# Deletion Sweep Worker验证记录

## 结论

ADR-0161的单物理域有界自动worker、耐久retry overlay和固定候选CAS已经实现。该能力会自动选择到期
obligation、调用显式注册的可扩展proof provider，并在provider暂时不可用、deadline或资源背压时持久化
指数退避。它不实现六个物理provider，也不把调度成功或retry写盘称为物理擦除。

## 已实现合同

- `DeletionSweepRequest`分别限制ack、retry、page、page rows、两类验证bytes、provider candidates/logical
  bytes/backend calls、退避和总deadline；非法域、future cutoff、零值或超硬上限在I/O前拒绝。
- 每次成功、retry或并发head变化后丢弃旧cursor并重新固定head；provider I/O在Engine锁外，最终提交复核
  selector的head、source commit、revision和revision commit。
- retry overlay以固定键绑定tenant/deletion/domain/source/target digest，保存attempt、绝对next time、低基数
  error code、错误摘要和row commit；更新使用expected attempt/commit CAS。
- selector在同一snapshot中用请求observer点读retry。future retry不会执行provider；到期overlay生成真实
  attempt/next time候选；身份、摘要或row commit漂移按corruption失败关闭。
- retry application与普通事务共用WAL、Storage prepared write、publish和recovery projection。proof成功提交
  同批tombstone对应retry key。
- BLAKE3 jitter使用固定context、domain byte、length-delimited ID、little-endian attempt；指数乘法饱和，
  时间和attempt全部checked。
- sweep聚合selector的resident/source/backend/CRC/codec收据和provider工作量；任一provider physical counter
  未知时，聚合结果也保持unknown。

## 正确性与恢复证据

单元测试覆盖retry行round-trip、row commit/key/digest/error-code损坏、缺失/错误CAS前任、指数退避边界、
跨调用确定性和unknown physical receipt传播。Engine持久E2E覆盖：

1. 两个worker并发消费同一未注册provider候选，只有一个retry CAS提交；
2. retry提交后原截止时间查询不再返回候选，attempt/commit/next time可从Storage精确读取；
3. 包含retry overlay的在线备份恢复后状态不丢失；
4. 推进到retry到期时间并注册provider后自动ack，provider收据返回；
5. ack提交后retry row与该域pending schedule同时不可见，其他域仍保持pending；
6. 全过程authority head、WAL、Storage、Retention runtime和备份恢复保持连续。

## 持久盘重复测试

测试根位于`${PERSISTENT_DIR}`的ext4挂载，不使用`/tmp`或tmpfs。2026-09-14本机拓扑为`${TEST_BLOCK_DEVICE} -> sdd`，
设备报告`ROTA=1`，型号为`Virtual Disk`，主机架构为x86-64。该环境不是独占物理机械盘。

同一持久E2E在编译预热后连续运行10次，全部通过；test-body wall样本为：

```text
1.42, 1.78, 1.61, 1.90, 1.49, 1.60, 2.25, 2.12, 1.54, 2.20 seconds
```

算术均值1.791秒，nearest-rank P95为2.25秒。该区间包含generation打开、逻辑retention、两次备份、
双worker retry、重开和proof ack，不是纯selector微基准，也没有对照臂或可靠leaf block计数。因此它只作为
持久虚拟盘软件E2E重复性证据，不用于声明HDD吞吐/P99，不授权改变Raw压缩默认、CRC runtime dispatch、
I/O队列深度、Direct I/O、`io_uring`或SIMD策略。

## 本轮门禁

- `cargo test --lib --all-features`：修复一次测试发现的高attempt位移截断后通过；
- deletion ledger专项单元测试与持久retention/deletion E2E通过；
- workspace all-targets/all-features、production build、strict Clippy、正式文档、架构和HTTP E2E在提交前执行；
- 所有新增/修改源文件低于3,000行，worker、retry、selector、reconcile和authority projection保持独立模块。

## 仍开放的生产门禁

- authority storage、WAL/PITR、secondary index、cache、snapshot lease、backup六个真实物理proof provider；
- maintainer常驻轮询、管理HTTP/SDK/C ABI入口、低基数运行指标与进程生命周期控制；
- hold建立/解除、backup inventory、到期备份删除和restore-before-read deletion manifest；
- 独占物理HDD上的cold/warm、超缓存、1/4/16并发、混合维护、leaf I/O、P95/P99和长稳；
- 当前提交的原生x86-64/ARM64功能、格式互换、故障、E2E和性能。交叉编译或虚拟盘结果不能替代。
