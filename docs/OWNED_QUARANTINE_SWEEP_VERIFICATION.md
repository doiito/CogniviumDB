# 长期隔离清理游标的操作句柄验证

- 日期：2026-10-09
- 先行设计：7582a428，[ADR-0423](adr/0423-owned-quarantine-sweep-capability.md)
- 实现及实际受测源码：5daa195b
- 结论：owned SPI 与相关消费者专项通过；后台周期/公平服务未接线

## 实际实现

ArtifactStore 新增可选 begin_owned_quarantine_sweep，返回 Send + 'static 的
单所有者游标。默认适配器返回明确 unsupported，不回退到同步/借用接口。
Local 私有 Borrowed/Owned 容器共享同一扫描/删除状态机；owned 的有限 store
操作句柄在原 reconcile reservation grow 成功后才 clone 路径及分配 Box。
原 governor、capacity/range/load counters、内存父池及清理故障 hook 都共享，
没有重新 open、新建预算或绕过原 captured account。

旧同步/借用合同仍先完整验证观察到的根，再 O(K) 选择全根最老 K 项。
新增 progress 只观察已完成耐久屏障的累计收据，错误/panic/fence 后不访问
文件系统，不清 fence，也不提前把树内删除计为完整成功。

本轮没有新增后台线程、Database 长期槽、busy 公平周期、grace 配置或公开
控制面。具备 'static 游标只是后台存储状态的所有权前提，不等于后台运行。

## 唯一运行及身份

证据根：target/verification/adr-0423.owned-sweep.R2Z0WbEu。
runner 的实际 handle 38201 于 2026-10-08 19:17:15 UTC 返回 exit=0；
stages 同时记录 COMPLETE 和 TERMINAL exit=0，不以观察超时判断完成。
19:14:59～19:17:15 共约136秒；component-build 19:15:04～19:15:55 约51秒。
各测试进程报告的执行 wall 合计约6.87秒，另有 inventory、身份绑定、
capacity guard、strict/static/cross 成本。不是对历史不同候选的节省比例实验。

冻结期间未改 HEAD/源码/文档/新增文件集合。实际 Cargo JSON 验证 build-finished
成功及唯一 library test artifact，其 executable 必须列入 filenames。运行前
inventory 精确核对 owned 8 项、借用 12 项和默认 adapter 用例；终态后源码、
runner、原程序 SHA 均再次通过。实际三程序已归档，非猜测 feature hash 文件名。

| 实际程序 | SHA-256 |
|---|---|
| API / api-tested.bin | 627a66f8efaae2ab2c897b31aa93c53999253d56cbae2138f78d699226a7ec83 |
| Local / artifact-tested.bin | 6a3c7308dbe5b40d22325708b00b27d7107d4a56c987753a39008be94a425e8a |
| Engine / engine-tested.bin | 08f586a6e2e83d66e59c568d35c5403ffaae8f2241cba1b8fbeae4e05dde14a2 |

stages.log SHA-256：6ebd0d6c27ef000ce74b58d19b222533275febf9ee1cc9e67e1faba0d82823da。
source.txt、source-files.sha256、runner.sha256、artifacts.sha256、实际命令及
各 stdout/stderr 保存在证据根。本次报告只绑定5daa195b，不称报告新 HEAD 已重测。

## 覆盖与实际结果

| 范围 | 通过项数 | 关键证明 |
|---|---:|---|
| 新 owned 合同 | 8 | 建立零 FS/工作、额外父费拒绝回滚、130 项跨线程 work=1 续跑/精确最老4项、store drop 后共享资源、纯观察/fence、共享 Error/panic hook 及 ParentSync、已完成前缀不重复、sealed 拒绝及两合法窗口账户 |
| 新未知适配器拒绝 | 1 | dyn ArtifactStore 默认 factory 明确 unsupported，预算不消费，无旧接口 fallback |
| 原借用根合同 | 12 | 原最老 oracle、O(K) memory、identity、只读前置、逐窗口保护及原账户规则未改变 |
| 扩展实际只读入口 | 1 | owned factory 不产生额外元数据/工作；现有只读 open/publication 合同 |
| 原 quarantine age | 7 | grace/mtime/name/unknown 和实际移动语义 |
| 原 nested tree | 4 | 嵌套安全校验、真实删除和父屏障合同 |
| 真实进程中断父用例 | 1 | 内含9场 exit/TERM/KILL；ignored child 由父显式调用，不算额外普通通过项 |
| 同步 limit / 真实 reader guard | 2 | 原同步最老清理、文件句柄 lease 防移动 |
| 实际 Engine 消费者 | 2 | 回收保护及耐久、实际维护 rebuild |

共38项实际测试通过，0失败/0忽略；其中9项新增、29项受影响合同/消费者。
RootRemoved panic 是被测试捕获的预期 fault，不隐藏测试失败。11个阶段中同一
用例只执行/计数一次；未为 owned factory 重跑整个 resource-governor 或 Engine。

三组件 all-targets/all-features 和 all-targets/no-default-features strict Clippy
均通过；格式、架构及正式文档门禁通过。原 check-arm64-cross.sh -j2 于
19:17:15 UTC通过，只有交叉检查证据，不是原生 ARM64 执行结果。

## 环境与未关闭项

Rust1.98.1、GCC /usr/local/gcc-14.2.0、原 ARM64 musl 链保持不变。
独占 target/build-retention-0389.6njPHW，jobs2、incremental0、遥测关闭，
TMPDIR 在本证据根；findmnt 为 /dev/sdd1 ext4，8 GiB capacity guard 保留。
这是持久 Virtual Disk 功能证据，不是物理 HDD 性能或 allocator RSS 认证。
主线用户 .gitignore SHA 仍为
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

后台长期槽及账户生命周期、busy 公平轮转/backoff、grace 持久/公开控制、
Retention HTTP/SDK/MCP、Ready 恢复、旧 moved_bytes 递归 fallback、历史驻留
父费用、主线 RecoveryPack 1ms 与 Retired 默认并发期限根因保持开放。
本轮没有全 workspace、production 构建、全客户端/config E2E 或 N 认证。
后续组合须取得新 L3、双原生/互换、物理 HDD/断电、质量/RSS/P99/安全及长稳
证据；未合入主线，execution_ready=false，完整原始目标不缩减。
