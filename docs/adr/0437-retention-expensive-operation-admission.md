# ADR-0437：Retention昂贵操作共享准入与打开尝试清理

- 日期：2026-10-09；基线a0efd6b5；状态：共享准入/Active清理已实现并专项验证，完整build协调仍Partial
- 承接ADR-0387/0436；原始全功能生产目标和所有未关闭门禁不变

实施记录：9797fba5先设计，eef8ce68真实并发反例失败后，b3cc7938实施，
30825884仅追加测试。14新增/151相关共165不同用例有效成功；strict/static/
原cross通过，见[验证](../RETENTION_OPERATION_ADMISSION_VERIFICATION.md)。
未交付完整build/Ready公开编排，不替代完整生命周期或L3/N，execution_ready=false。

## 计划与本单元边界

完整build/Ready协调需要先有同一Database的非排队昂贵操作准入。当前
restore_active_snapshot可以同时开始多个完整open/scrub/catch-up，后启动的
attempt覆盖前一个；重验闭包返回错误或panic还会留下Opening。本单元先关闭
这一共享并发/清理缺口，再推进build协调器，不把准入原语等同公开build实现。

后续协调器必须从固定Building/source捕获之前到Ready短提交或取消始终持有
同一permit，覆盖profile、build、exact-seed隔离、final-open及提交重验；保留
source snapshot/pins至终点。Ready仍走原Integration/WAL，业务head推进不改变
固定target；显式fail竞争要在最后短gate下复核原Building。完整Ready故障/进程
矩阵通过前不开放build HTTP。上述完整工作不因本次拆分而削减。

## 细节设计

1. Engine retention_runtime新增admission模块，每个ActiveRetentionRuntime内置
   一个AtomicBool，不建第二资源池、队列、线程或后台重试。try_acquire一次
   compare_exchange Acquire，忙503 RETENTION_OPERATION_BUSY；owner是不可Clone/
   Copy的借用RAII permit，Drop以Release归还。无自旋、sleep，成功准入/释放
   无堆分配；busy沿用现有Error有界code/message字符串。跨线程
   移交受Rust借用约束；panic=unwind归还，process exit由进程回收，不声称跨进程锁。
2. 上层runtime暴露仅Engine可见的try_admit_operation，后续build/isolated
   scrub/catch-up编排复用它；工厂/算法SPI不引用Engine锁，不能新增算法专属gate。
   本单元实际接入Active重开；目前测试中的孤立open_candidate仍是低层内核，
   不冒充已接通所有公开管理入口。新上层入口必须复用此准入。
3. 无Active与精确已安装record/head的轻量复用不占昂贵permit；精确复用仍检查
   原fence。需要重开时先取permit，再复查精确缓存，避免先前观察与准入之间
   已安装候选造成重复扫描。busy拒绝发生在begin_open、factory、artifact及
   authority I/O之前，不改attempt/error/installed状态，不持global commit锁。
   不能把普通业务delta同步或已安装provider读取串入昂贵操作gate。
4. begin_open之后建立栈上OpeningAttempt guard。整个candidate open、重验闭包、
   身份/head比较和install统一收集Result，所有正常错误都finish_failure，保留
   原稳定error code并清除自己的Opening，旧verified handle始终保留。
5. OpeningAttempt Drop只清除仍属于自己的attempt；unwind/提前返回不会遗留
   Opening，也不会清除较新attempt、fence或旧installed。异常诊断使用固定bool
   标记，在Drop内不格式化/分配字符串；snapshot映射为
   RETENTION_RUNTIME_OPEN_ABORTED，紧凑read_status计入has_error。新尝试、正常
   finish/install及无Active清理重置标记。Drop不能panic；poisoned guard仅用于
   清理本attempt，不unpoison、不宣称修复原state锁。permit最后释放，覆盖清理。
6. 不更改持久格式、HTTP/auth/DTO、deadline、内存/I/O cap、默认并发或既有
   故障样本。原Active同步失败fence与WAL不确定结果策略保持不变。

## 验证卡与证据失效范围

负责人：主代理。生产影响为Engine retention_runtime admission/state；直接消费者
为startup/恢复Active安装、commit后projection同步、retention control/health与
reaper，后续build协调器。已有0436公开写/工厂规范化证据不被测试修改作废，但
旧runtime结果不能证明新的并发组合。无运行中验收链；不改main用户.gitignore，
不清盘、不上云。

- 设计先commit；用现有restore入口及阻塞ArtifactStore做真实并发反例：第一次
  到达range-open后，第二次必须busy且不得触发第二次I/O/改attempt。释放第一个
  线程后再断言，失败也不能挂住测试；旧实现应实际行为失败，而非编译反例。
- L1：permit唯一owner、错误/unwind释放、数据库间独立、线程竞争；实际runtime
  busy零I/O/零状态副作用、原内存退款、原错误后可重试；真实分页制品open成功后
  revalidate Err与panic均清理且可重开；固定aborted诊断；旧已安装handle保留，
  精确复用/业务读取在held permit期间仍可用且不重扫；未安装open竞争必须busy。
- 稳定L2：Engine retention_runtime全模块、control/catalog相关、projection_sync/
  retention_projection catch-up、恢复/backup与实际Ready/Active消费；runtime和
  Paged工厂直接消费者。沿用原并发、期限及故障样本，不默认重跑整个Engine、
  WAL/Storage全量、workspace、production或不相关SDK/E2E。
- 稳定候选冻结HEAD/源码/runner；Cargo JSON绑定实际程序SHA、命令、inventory、
  编译与测试wall和终态。strict root default/all-features、fmt/架构/正式文档及
  原arm64 cross。Rust1.98.1/GCC14.2.0/原musl、jobs2、持久TMPDIR/8GiB保护不变。
- 本单元不改变默认算法，不重复无关30对性能认证；生命周期批次仍需L3/
  production、完整Ready故障/进程、五SDK/MCP写、双原生/互换、真实HDD及全部N。
  Atomic gate的O(1)结构不是P99性能证明，不以Virtual Disk或cross代替硬门禁。
