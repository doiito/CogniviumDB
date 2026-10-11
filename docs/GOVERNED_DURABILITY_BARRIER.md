# 共通有界耐久屏障与验证记录

- 日期：2026-10-11；状态：共通组件L1/L2通过，B发布接线见后续记录
- 先行设计b4bd2b34/65bcf8ac：[ADR-0475](adr/0475-governed-durability-barrier.md)
- 生产受测a8455f14；最终测试门闩4336ec17
- 动机：[并发同步等待与开放期限失败](RETENTION_CONCURRENT_SYNC_DIAGNOSTIC.md)

后续进展：ADR-0476已实现[Local显式存储发布接线](WORKSPACE_DURABILITY_PUBLICATION.md)，
ADR-0477再交付[Retention/Engine冻结资源与可选策略](RETENTION_PUBLICATION_POLICY_VERIFICATION.md)，
原默认与性能裁决未改变。
以下“A本轮未接线”是该次交付的历史边界，不表示后续Local SPI仍不存在。

## API与责任边界

`cognivium_resource_governor::durability`提供DurabilityBarrier、
SyncBarrierAccounts、SyncBarrierReceipt、FileSyncBackend和BlockingFileSync。
首backend调用File::sync_all，成功表示实际完成同步；提交或排队不是完成。
没有引入unsafe/native依赖或io_uring实现，不假称同步trait已经覆盖异步
提交/完成/取消合同。后续异步backend需独立设计，不更改此完成语义。

strict账户捕获复用原capture_write_operation，只在新
capture_required_write_operation中额外拒绝无observer。原capture维护
语义及原方法实现保持；无第二账户/observer、续期、补额或调度domain。
绑定保留只读/原期限/累计帽/封印/冲突校验。worker显式持有同一账户，
不假定TLS会自动跨线程，不支持在不受治理的后台线程中另做隐藏I/O。

屏障借用调用者的File切片，不clone FD、不按文件数创建heap队列；每个
切片条目至多处理一次，条目身份与FD原所有权/额度仍由调用者保证。
文件数≤4096、参与者1～8（包含调用线程），最多七个新scoped worker。
启动门闩在所有spawn成功前禁止backend工作；任一spawn失败释放门闩并
join，无部分隐蔽同步。原设备调度器继续控制实际准入和公平性。

每个新worker显式256KiB stack及64KiB保守治理费用、固定控制4KiB，由
传入原父预算在启动前预付、所有join之后释放；不额外新建内存池。计算
checked，拒绝时不调用backend。治理费用不是完整进程/内核RSS证书，
实际RSS及原生双架构仍须非功能门禁。空输入仍要求原有效写账户/期限，
但不创建worker、预留控制内存或产生I/O。

每个文件经原metadata_operation_until计费，原账户与调用方绝对期限
取严格边界。晚完成记录实际I/O但返回期限错误；整个屏障结束再检查
账户及期限。成功收据只有全部条目成功后产生。错误停止后续工作，
已开始调用必须settle/join，保留已尝试项中最低索引的原StableError。
panic只暂存以停止工作、等待全部worker后resume_unwind；permit按取消
记账。不自动重试、降并发、补额或将已提交当成功。

内核阻塞同步不可在此接口中即时中断；接口保证不逃逸/返回前join，不
承诺硬实时取消。调用者不能在Err后publish/install/Ready/WAL，也不能
在在途调用未settle时误封印原账户。定制backend必须遵守同一完成合同。

调用模式（files为调用者已有、计费并独占的文件句柄）：

```rust
let barrier = DurabilityBarrier::new(4)?;
let receipt = original_io_operation.run(|| {
    barrier.sync_files(
        &files,
        SyncBarrierAccounts {
            memory: &original_build_memory,
            governor: &original_device_governor,
            context: original_io_context,
            deadline: original_absolute_deadline,
        },
        &BlockingFileSync,
    )
})?;
// Only a successful joined barrier permits subsequent publication steps.
assert_eq!(receipt.files_synced, files.len());
```

本轮没有接入LocalArtifactStore的发布路径或改变其默认策略；因此不是
旧期限失败修复或端到端提速。原write_final同步和Manifest/install顺序
保持。B单元需先设计显式可选接线、有限待同步FD所有权/父费和Manifest
之前的屏障；其后C按真实恢复/故障/性能及双架构证据决定默认策略。

## 实际验证与复用

旧已编译rlib上的strict API探针确实E0599（原capture仍存在）；原Cargo
JSON、旧rlib SHA与原错误保留。这证明新增严格surface缺失，不把旧维护
capture称为错误或伪称原生产后台已漏计。两次局部测试编译失败为E0373
闭包借用及E0277重复引用，仅修测试接线；失败终态均保留。

局部12通过后增加并发原帽反例，a8455f14一次完整治理模块回归：123通过/
4ignored，含13新及110相关；覆盖既有stream/directory/tree/容量/调度/
账户消费者。严格component/root、默认root、原ARM cross和静态门禁均
通过；Engine只编译检查，不将其当运行结果。

随后仅加固cfg(test)门闩，避免测试断言失败令joined worker永远等待。
4336ec17独立TimedBarrier超时唤醒全部等待者，支持原循环会合；时限只
防测试死锁，不参与产品期限。只重测两个受影响并发合同和新增缺peer
反例，component严格/原cross/静态通过，不重跑完整模块或Engine链。

本轮去重124不同通过（14新/110相关），4ignored不计：123原模块中两个
受影响项已由最终夹具重测替换，再增加缺peer1。原局部12、重测两项不
重复加数；当前inventory128不表示本轮最终程序执行128项，也不把不同
候选拼成一次不存在的完整链。生产源码未变且其他测试不变的结果复用有
源差异证明。两份实际程序各自gzip和SHA保存，不能拿被覆盖的同名target
路径冒充旧程序仍存在。

新增合同含：原账本缺失/跨线程同账本/无续期或第二预留、domain/显式冲突/
只读/封印/过期、配置/数量/父内存与线程费拒绝零I/O、串行与四/八路真实
八文件fsync及字节对照、确定性并发上界/条目唯一、各spawn槽失败零I/O、
串/并行原metadata帽耗尽、原/更严调用方晚完成、错误/unwind必须等其他
在途调用/原permit与父费释放、最低尝试索引原错误、缺peer有界失败。

## 证据、成本与剩余范围

本worktree target/verification：

- adr-0475-old-surface：旧rlib探针E0599，不计成功测试数。
- adr-0475-l1与l1-fixed：handle54079/固定脚本终态101，分别测试编译
  借用和引用错误；未执行产品行为。
- adr-0475-l1-ready：handle61884，05:07:28 UTC exit0，局部12通过。
- adr-0475-l2：handle42238，05:11:10 UTC exit0，a8455f14完整模块及检查。
- adr-0475-gates：handle76802，05:16:30 UTC exit0；handle62600于
  05:17:11 UTC final-cross exit0，最终4336ec17仅测试变化的补验。

原模块程序SHA256：881a6f7e0980b64e45f286fa90c3c32d3d5b0c8726ee79d7d27d3726adb1ad6b。
最终夹具程序SHA256：d15a0ab8019bc5bb0b392f915a10d3bec9ea526959594b555a73583bc6eb8e4d。
两次postflight核对逐case inventory/结果、生产差异、旧capture方法不变、
gzip身份、124构成、用户main .gitignore不变及未关闭项；最终JSON SHA256：
0505603c2b98cc2fe7674fdb9bdedb2e46094c513126e77aa23e908216daad0d。

模块编译/guard3.040秒、harness2.75秒/guard3.040秒；root strict22.043秒、
default20.050秒、原cross29.040秒。夹具补验只重建小target及三个精确用例，
缺peer0.02秒；没有重复全workspace软件/production/全SDK/26进程或原
Retention组合。HEAD/源码/docs/runner运行期间冻结，等待原handle终态。

原Rust1.98.1/GCC14.2.0/ARM链、jobs2/incremental0、持久ext4 TMPDIR/
8GiB保护保持；无专门清盘/上云，不改用户main .gitignore。所有新增源文件
≤3000行，按账户wrapper、共通算法/backend、行为合同和测试门闩拆分。

后续B/C接线与性能裁决、原三项期限失败及历史paged慢尾、全26/全SDK/
workspace/production L3和全部原N、双原生/互换/物理HDD/真实模型/质量/
RSS/30对性能/长稳/安全/fuzz仍开放。交叉编译不替代原生ARM64，不宣称
同步已加速。未合主线或发布，execution_ready=false，完整产品目标不缩减。
