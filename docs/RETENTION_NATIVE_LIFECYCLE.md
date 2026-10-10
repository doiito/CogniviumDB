# Retention原生激活与回滚

嵌入式Rust现提供`Database::activate_retention_generation`和
`Database::rollback_retention_generation`。原生专项及0446后续默认并发132项
通过，但当前HTTP两项失败，仍不可集成/发布，见[最新验证](RETENTION_RESIDENT_SORT_VERIFICATION.md)。
新操作尚未接入HTTP、五SDK或MCP；已有register/build/fail客户端不受此改变。

## 调用合同

宿主必须提供可信的system管理身份与`RetentionManageScope`；Rust结构不是
网络认证凭据。先用[登记](RETENTION_REGISTRATION_FAILURE.md)和
[构建](RETENTION_BUILD_READY.md)得到Ready代际，再显式激活。每个操作使用
独立幂等key，并保存请求、key和收据，不将构建与激活当成同一原子事务。

以下为已有`db`、可信`scope`、Ready收据及当前active观察值时的调用形态，
不是独立可执行示例：

```rust
use cogniviumdb::{Deadline, RetentionSwitchLimits, RetentionSwitchRequest};

let request = RetentionSwitchRequest {
    generation: ready.view().generation,
    expected_active: observed_active, // Option<u64>；首次激活显式None
    limits: RetentionSwitchLimits::default(), // 必须不超过服务端配置
};
let receipt = db.activate_retention_generation(
    "system", "retention-activate-001", &request, &scope, Deadline::unbounded(),
)?;
let original_outcome = receipt.view();
// 保留receipt owner至使用完成；该owner持有受治理响应费用。
```

回滚用相同请求类型调用`rollback_retention_generation`，目标必须为Retired，
`expected_active`必须为当前不同的非零代际。激活目标必须为Ready；None仅
表示“目前没有active”的CAS，不是跳过检查。JSON DTO也要求显式
`expected_active`（包括null），严格拒绝未知、重复、负数、非整数及溢出字段。
当前没有可据此直接调用的新HTTP路径。

## 工作、期限与并发

候选完整打开和历史校验在提交锁外进行。最终提交只接续已验证前缀之后的
suffix；最多64个提交，请求只能收紧。身份、原active或冻结记录变动返回
`RETENTION_SWITCH_CAS`，tail超额返回可重试`RETENTION_CATCH_UP_LIMIT`，
不会在锁内回退全量扫描或自动忙重试。64条是工作上限，不是P99时延保证。

请求默认30秒、1000万candidate、128GiB逻辑I/O、256GiB设备I/O、100万metadata
操作；这些是有限上限，不是预分配。请求不得扩大服务端open配置；较小服务端
需要显式收紧。caller绝对期限与请求期限取min，阶段之间不重置；同一次尝试
共用累计预算、设备观察域、父内存及每DB单昂贵操作permit。竞争不排队，
返回`RETENTION_OPERATION_BUSY`或短提交gate的`RETENTION_WRITE_BUSY`。

已验证前缀是绑定实例、artifact/config、authority chain、delta lineage、父
预算和期限的不透明线性能力，不可跨进程/跨实例复用。任何尝试失败即失效。
它不是Merkle磁盘健康证明；冷恢复与scrub仍必须验证实际声明字节。

## 收据与恢复

同key、同操作/目标/CAS/限制/可信身份返回原commit、trace与Active操作结果，
即使后来该代际已退休。重放在昂贵准入之前，不重新打开候选；原收据不表示
当前仍active或健康。请求语义漂移冲突，不应通过换key掩盖不确定提交。

WAL前失败不新增耐久切换；WAL开始后错误或unwind会fence数据库/runtime。
实际耐久记录、Catalog和候选coverage一致后才安装；安装失败要求恢复，不能
仅凭逻辑收据宣称runtime可用。遵循原恢复流程重开后，用原key恢复原结果。
旧读者保持原lease，旧大overlay在提交锁释放后析构，不等于物理artifact回收。

## 仍待交付

独立公开catch-up、scrub、reclaim及新切换的HTTP/SDK/MCP接线、当前HTTP失败与
历史并发间歇根因、稳定生命周期L3、双原生/互换、物理HDD及30对/RSS/P99/长稳/安全认证
仍开放。内部候选suffix能力不等同独立公共catch-up API，也不等同生产认证。
