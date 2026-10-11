# Retention原生增量追平

嵌入式Rust提供`Database::catch_up_retention_generation`，返回真正拥有候选实例、
读租约和累计预算的`RetentionCaughtUpGeneration`。支持Ready/Active/Retired，
不会把原生命周期伪装成Active，也不会仅返回报告后丢弃实例。本原生单元
L1/L2通过，见[验证](RETENTION_NATIVE_CATCH_UP_VERIFICATION.md)与
[设计](adr/0467-owned-native-retention-catch-up.md)。HTTP跨请求所有权与取消
现已接线，见[HTTP指南](RETENTION_HTTP_CATCH_UP.md)；其关联L2有构建期限
失败开放，五SDK/MCP追平helper尚未接线。完整生产认证仍开放，未合主线或发布。

## 准备、观察与推进

宿主提供可信system管理身份与`RetentionManageScope`；这些Rust值不是网络
认证凭据。先登记并构建Ready代际。以下假定已有db、可信scope和generation，
是调用形态，不是独立可执行程序：

```rust
use cogniviumdb::{Deadline, RetentionCatchUpRequest};

let request = RetentionCatchUpRequest {
    generation,
    limits: Default::default(),
};
let caught = db.catch_up_retention_generation(
    "system", &request, &scope, Deadline::unbounded(),
)?;
let initial = caught.response()?;
// 可保存initial作观察；它不是能恢复实例或租约的凭证。
let caught = caught.advance()?;
let latest_fixed_head = caught.response()?.observed_head;
// 不需要消费时：drop(caught)，立即释放候选、读租约、费用和共享permit。
```

初次打开经工厂SPI验证实际完整制品及authority覆盖，随后只重放到本次冻结
head。`advance(self)`消费旧句柄，以原实例和线性前缀证明验证新suffix；
成功返回新句柄，失败释放全部候选所有权。同head不重新打开base、不扫描
历史或delta，不新增候选工作、逻辑I/O或设备I/O；这不是磁盘健康缓存。
冷打开和fresh scrub仍检查实际声明字节。

观察DTO含generation/state/base_seq/catalog_revision/observed_head、完整制品
验证计数，以及累计examined/applied commits/mutations、候选、逻辑I/O、
实际设备读写/metadata。它是固定快照，不代表调用之后的最新head。请求和
观察均可严格JSON持久化，精确保留u64；不得先经过JavaScript Number。
句柄字段私有，不可Clone/Serialize/Deserialize，也不可跨Database/进程恢复。

## 激活、回滚与Active刷新

Ready候选可由`caught.activate(key, expected_active, &scope)`直接消费；Retired
候选使用`caught.rollback(key, expected_active, &scope)`，后者要求非零当前
Active代际。scope摘要须与准备身份相同。None是“没有Active”的明确CAS，
不是忽略检查。两方法复用原switch提交者、原语义digest和幂等账本，不
重新打开已经验证的base，也不递归获取昂贵permit。

```rust
use cogniviumdb::RetentionSwitchRequest;

let original_switch = RetentionSwitchRequest {
    generation: request.generation,
    expected_active: observed_active,
    limits: request.limits,
};
// 在调用前保存original_switch、可信scope语义和key，用于不确定结果确认。
let receipt = caught.activate("retention-prepared-001", observed_active, &scope)?;
let original_outcome = receipt.view();
// receipt owner持有响应费用，使用完成后释放。
```

最终短提交gate内重新检查目标/CAS，并受原最后suffix帽推进。WAL前失败不
提交；WAL开始后的错误/异常沿原fence与恢复规则处理。不要自动换key或盲目
补偿。重开后用普通`activate_retention_generation`/`rollback_retention_generation`
和保存的原请求/原key确认原commit/trace；不能依赖旧句柄恢复。原收据不
表示该代际目前仍Active或健康。

对实际Active候选可调用`caught.refresh_active()`：同一短提交gate内完成最后
suffix和非prospective authority证书后，仅替换易失runtime。返回的
`RetentionCatchUpReceipt.view()`是实际累计观察；owner保留4096字节响应
费用。刷新不新增WAL/audit、不改Catalog水位/激活时间，也不会清除任何
fence。失败保持旧runtime；原读者继续持有有效旧lease，旧实例在runtime与
commit锁外析构。这不是灾后修复或新耐久提交。

## 有界资源与使用纪律

复用`RetentionSwitchLimits`的有限默认与服务端配置。caller绝对期限和请求
期限取min；`advance`及消费不得延长期限或补充候选、逻辑/设备I/O、metadata
额度。最终suffix最多64条提交，只能收紧，不能超服务端catch-up帽。
64条是工作上限，不是P99时延保证。各方法没有隐式重试或无界追赶循环。

每DB至多一个共享昂贵操作，句柄持有permit直到消费或Drop，空闲句柄会
阻止其他昂贵操作；业务提交仍可推进。到期不是自动销毁：消费方法到期失败
并释放，借用型`response()`到期失败仍保留原owner，调用方必须Drop。
不要把句柄放入无限缓存或等待人工操作的长期会话。只读副本允许准备/
advance观察，禁止激活、回滚和安装Active刷新。

该机制减少同实例重复前缀工作，不是新增磁盘Merkle健康证书，也不替代
完整物理HDD、原生ARM64、30对性能/长稳/安全或全产品认证。
