# Retention原生固定源构建

当前开发分支已实现嵌入式Rust `Database::build_retention_generation`，从已登记的
Building构建、发布、最终目录完整打开，再耐久提交Ready。专项故障验证通过，
后续无副作用预检已消除确定的无效I/O，当前候选runtime默认并发29项及相关
L2通过，见[预检验证](RETENTION_REPLAY_PREFLIGHT_VERIFICATION.md)；历史间歇根因
不据此全部关闭。[HTTP构建](RETENTION_HTTP_BUILD.md)现已专项交付，见[网络验证](RETENTION_HTTP_BUILD_VERIFICATION.md)；
五SDK/MCP构建helper后续已专项交付，见[客户端验证](RETENTION_NATIVE_MANAGEMENT_VERIFICATION.md)。详见[设计](adr/0438-retention-build-ready-coordinator.md)与
[实际验证及失败](RETENTION_BUILD_READY_VERIFICATION.md)。不是全产品生产就绪声明。

## 使用与易用性

先按[登记说明](RETENTION_REGISTRATION_FAILURE.md)取得Building收据，保留其
generation与幂等key。数据库必须已有非零权威head；非零head但四张保留表为空
可以构建合法空代。宿主负责可信管理身份，Rust Scope不是网络认证凭据。

已有 `db`、可信 `scope` 和登记收据时，调用形态如下：

```rust
use cogniviumdb::{Deadline, RetentionBuildRequest};

let generation = registered.view().generation;
let request = RetentionBuildRequest::default();
let outcome = db.build_retention_generation(
    "system", generation, "document-retention-build", &request, &scope,
    Deadline::unbounded(),
);
match outcome {
    Ok(receipt) => {
        let logical = receipt.view(); // 原generation/state/commit/trace
        let physical = receipt.progress(); // 本次独立I/O及隔离进展
        // 使用logical和physical；最后receipt owner销毁才退款。
        let _ = (logical, physical);
    }
    Err(failure) => {
        // 保留原错误及完成的物理动作；错误不等于制品不存在。
        let _ = (failure.error(), failure.progress());
    }
}
```

登记与构建使用两个不同key，是两次显式耐久操作，不是一个原子事务。
构建不会自动Active、自动Failed或激活其他代际。普通业务提交可以在构建中
推进；base/delta固定为登记时target，原生激活负责追平，不能替换成最新head。

## 预算、重试与恢复

`RetentionBuildRequest`全为u64，严格拒绝未知/重复/负数/非整数/溢出字段，
缺省有限。默认deadline为1小时，workspace/external为64/64GiB、combined为
128GiB、operation memory为512MiB、candidate为1000万、logical/device I/O为
128/256GiB、metadata操作为100万。它们是上限，不是预分配磁盘或内存。
external scratch允许0，其他资源必须非零。不能扩大原服务端root/open限制；
较小服务器需要调用者显式收紧请求。绝对caller期限与请求取min，阶段不重置。

source/profile/验证复用同一工作账本，真实受治理I/O使用同一scoped observer。
每DB一个非排队昂贵permit与Active重开共享；竞争503语义为
`RETENTION_OPERATION_BUSY`，最终短提交gate竞争为`RETENTION_WRITE_BUSY`。
源读取、排序、制品验证不持有全局提交锁；源snapshot/pins保留至Ready或退出。

同key、同generation、同全部限制和同管理身份恢复原Ready收据，即使当前已
Failed/Reclaimed、重启或备份恢复；精确重放不取昂贵permit、不读源或制品。
同key语义漂移冲突，换key不能替代不确定提交恢复。只读实例连既有收据也拒写。

发布后未Ready的最终目录仅在完整seed匹配并取得独占claim后隔离，再按原源
重建；未知目录失败关闭，不覆盖/删除/收养。失败的`progress()`仍可能报告已
完成的`recovered_publication_bytes`。不存在丢失的内存收据时自动采用目录的捷径。

Storage prepare后、WAL前最后检查期限，取消退款且同key可重试；WAL开始后
完成或fence，不追加取消点。Ready已提交而observer退出才到期时，调用可能
报失败但提交已存在，应同key恢复，不能回滚或删除已绑定制品。
`progress()`中None是未启动/观测不可用，不是重新补零的账本；幂等重放的
进展为未启动默认值，不伪造首次物理I/O。Serialize只输出逻辑收据。

## 未交付范围

HTTP build及五SDK/MCP三项管理写后续已专项交付；原生activate/rollback见
[原生生命周期](RETENTION_NATIVE_LIFECYCLE.md)，后续原生默认并发通过，但当前
HTTP两项仍失败，见[最新验证](RETENTION_RESIDENT_SORT_VERIFICATION.md)。新切换的
HTTP/SDK/MCP、独立公开catch-up/reclaim/scrub、长稳窗口预检仍待交付。
历史并发失败根因、新组合L3/production、双原生/互换、
物理HDD、30对/RSS/P99、断电/安全/fuzz/长稳认证仍开放；不把交叉编译或虚拟
磁盘上的成功场景当成这些认证。
