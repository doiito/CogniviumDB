# Deletion Legal Hold验证记录

## 结论

ADR-0162的Deletion Ledger legal hold建立/解除内核、Engine管理API、WAL/Storage原子投影、schedule/retry
联动及并发proof fence已经实现；ADR-0163又交付独立权限、双主体HTTP/OpenAPI、三语言SDK和C ABI入口。
组织外部工单/签章与WORM审计仍不计为完成。

## 已实现合同

- `establish_hold`、`release_hold`与单域ack共用一个append-only revision内核；每个successor只能发生一种变化。
- 建立hold要求record尚未complete、当前无hold、source规范且reason为有效BLAKE3摘要；解除要求当前确有hold。
- `establish_deletion_hold`和`release_deletion_hold`都要求调用者提供expected revision与revision commit，固定
  Storage authority前任后使用已有`ApplyDeletionRevision`提交。
- 建立hold同批写入Ledger并删除所有pending schedule和retry overlay；解除只重建仍pending域的schedule，
  已ack域及proof保持不变，retry从attempt 0重新开始。
- reason明文只在调用栈中用于摘要，不进入DeletionRecord、idempotency key、audit或Outbox；source作为稳定治理
  机构标识保存，上限256字节。
- 请求使用内容绑定的内部idempotency key；完全相同的建立/解除重试返回原commit，不生成新revision。

## 测试证据

纯内核测试覆盖建立→held拒绝ack→解除、重复/不存在hold、revision单调、obligation逐字节不变。schedule测试
证明建立产生六个schedule加六个retry tombstone，解除只产生六个pending schedule put。

持久Engine E2E覆盖：

1. 空reason和stale revision在WAL/Storage head不变时失败；
2. 建立hold提交后相同请求幂等重放，持久record只含reason digest；
3. held deletion ID不再出现在对应域schedule，而其他deletion仍可选；
4. 含hold的在线备份恢复后hold、proof和revision不变；
5. 解除hold提交及幂等重放后，仅五个仍pending物理域恢复，LogicalVisibility和Cache proof不回退；
6. WAL/PITR provider在旧head进入锁外I/O后，hold先提交；provider返回的有效evidence仍因head fence冲突，
   不能越过hold确认；最终WAL/PITR obligation保持pending；
7. 再次解除后系统回到可调度状态。

## 持久盘重复性

测试根位于`${PERSISTENT_DIR}` ext4，底层`${TEST_BLOCK_DEVICE} -> sdd`报告`ROTA=1`但型号为`Virtual Disk`，不是`/tmp`或
tmpfs，也不是可认证的独占物理HDD。

完整retention/deletion/retry/hold/三次backup/reopen/provider-race E2E连续10次均通过，test-body wall为：

```text
48.86, 2.38, 1.96, 1.93, 2.05, 2.06, 2.01, 2.15, 2.00, 2.18 seconds
```

中位数2.055秒，算术均值6.758秒，nearest-rank P95为48.86秒。首样本出现明显共享虚拟盘长尾；不能删除该
样本或用后九次约2秒的结果掩盖P95。该测试不是hold单操作A/B，且没有可靠leaf block计数，只证明持久路径
重复正确性并暴露环境抖动，不形成HDD性能认证，也不授权SIMD、压缩、Direct I/O或`io_uring`变更。

## 仍开放

- production binary socket级hold正向E2E、外部工单/签章身份绑定及不可变WORM审计；
- 六个真实物理proof provider、restore-before-read deletion manifest和backup inventory；
- 进程退出每个hold WAL/Storage边界的专项故障注入；现有通用WAL恢复与真实backup/reopen已经覆盖普通路径；
- 独占物理HDD的cold/warm、1/4/16并发、混合维护、leaf I/O、P95/P99/长稳；
- 当前提交的原生x86-64/ARM64功能、格式互换、故障与性能门禁。
