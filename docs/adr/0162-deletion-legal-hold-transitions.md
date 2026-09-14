# ADR-0162：Deletion Ledger Legal Hold 耐久状态转换

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0134、0153～0161

## 问题

DeletionRecord 已预留 `hold`，proof registry和selector也会拒绝held record，但当前revision内核只允许单域
ack，不能建立或解除hold。删除意图形成后到六个物理域全部完成之间仍可能收到诉讼保全、监管冻结或事故调查
要求；如果只能依赖Artifact旧版本的`legal_hold`，它已经在逻辑retention事务后退出current view，无法与当前
Deletion Ledger和并发proof形成同一authority fence。

仅在进程内暂停worker也不安全：重启、备份恢复或另一个maintainer仍可继续执行。hold必须是WAL/Storage耐久
revision，并原子移除pending schedule与retry；解除时再以新revision恢复仍pending的域。

## 决策

### 1. revision保持单一变化

Deletion successor只允许以下三种互斥转换之一：

1. 无hold时确认恰好一个pending物理域；
2. `None -> Some(DeletionHold)`且所有obligation逐字节不变；
3. `Some -> None`且所有obligation逐字节不变。

三种路径都要求intent不变、revision加一、revision commit严格增加。建立hold时`established_at`必须等于新
revision commit；source为trim后1～256字节，reason只保存BLAKE3摘要。已complete记录不能再建立hold，已存在
hold不能覆盖，解除不存在的hold失败关闭。hold期间ack仍被provider和successor内核双重拒绝。

WAL继续使用已有`ApplyDeletionRevision`，不新增旁路日志或可绕过CAS的管理记录。Engine请求携带
expected revision与expected revision commit，最终提交再次精确读取Storage predecessor。

### 2. schedule和retry原子转换

建立hold的同一Storage batch：

- 更新Deletion Ledger revision；
- tombstone每个仍pending域的schedule row；
- tombstone每个仍pending域的retry overlay。

解除hold的同一batch为每个仍pending域写入绑定新revision的schedule row；已ack域不复活。原始
`retention_until`已经到期，因此解除后立即可选；retry attempt从0重新开始，避免冻结期间保留失效的错误状态和
未来时间。schedule/retry/ledger任何部分失败都不得发布。

### 3. API、隐私和审计

Rust管理API为`establish_deletion_hold`和`release_deletion_hold`。请求包含source、reason、expected revision与
expected revision commit；reason非空且有长度硬上限，持久记录、idempotency key、audit、Outbox和指标都不
保存reason明文。响应复用`ManagedWriteResponse`并产生低基数`deletion.hold_established`或
`deletion.hold_released`事件。

后续HTTP/SDK入口必须要求独立删除治理权限，鉴权先于body解析；普通resource writer不能隐含获得hold权限。
本ADR先完成内核和耐久路径，不用未接管理面冒充外部API已经交付。

### 4. 并发与恢复

proof provider在旧head完成I/O后，若hold先提交，则proof的authority-head fence失败且不能ack。两个建立、两个
解除、建立与ack竞争均由同一commit guard和revision CAS决定唯一合法winner。idempotency只重放字节相同的
请求，不能用同一key替换source或reason。

checkpoint、WAL tail、backup/restore都重放相同revision与schedule mutation。恢复后held record没有pending
schedule和retry；release后仅未确认域重新出现。

## 模块边界

- `deletion-api`：纯hold successor构造与通用单变化验证；
- `engine/deletion_ledger/hold.rs`：请求验证、固定前任、规范摘要和durable commit；
- `engine/deletion_ledger/schedule.rs`：hold/release/ack三类投影差分；
- `engine/deletion_ledger/retry.rs`：规范retry tombstone；
- HTTP/SDK/maintainer后续仅调用公开Engine API，不复制状态机。

文件继续保持3,000行以内；BLAKE3、Storage、WAL、资源治理和错误类型复用共通实现。

## 硬门禁

1. 建立/解除各自只改变hold、revision和revision commit，intent/proof逐字节不变；
2. hold建立与六域schedule/retry清理同一commit，解除只恢复pending域；
3. held selector返回空而不是把held Ledger与旧schedule解释为普通skip；
4. stale revision、错误tenant/deletion、重复建立/解除、空/过长source/reason全部零提交；
5. hold与provider并发时最多一个revision提交，旧head proof不能越过hold；
6. restart、checkpoint、backup/restore保持record、schedule和retry完全一致；
7. reason明文不得进入WAL、Storage payload、idempotency、audit、Outbox、日志或receipt；
8. x86-64/ARM64的reason digest、revision JSON、schedule集合与错误结果一致；
9. 全工作区、production、Clippy、文档、SDK/C ABI、HTTP E2E和3,000行门禁通过；
10. 真实物理HDD与双原生证据仍是最终发布门禁，不能用`/tmp`或虚拟盘替代。

## 非目标

- 不允许hold撤回已经完成的物理擦除，也不伪造已ack域；
- 不在hold内保存案件、用户或原因明文；
- 不把本内核API声称为已完成HTTP控制面、双审批或外部不可变审计；
- 不因hold减少I/O而改变CRC、压缩、SIMD或I/O backend默认值。
