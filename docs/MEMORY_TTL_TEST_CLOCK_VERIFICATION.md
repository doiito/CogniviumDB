# Memory TTL 确定性测试时钟验证

日期：2026-10-06。状态：专项通过；两次新组合均失败，权限修正后暴露推理池测试的瞬态观察前提，不是完整通过。
设计`01b82e44`（ADR-0369），受测源码`133511fb`。

最新续接：ADR-0370实现`0d7b6c4e`包含本时钟修复；其完整workspace重检于06:28:24 UTC退出0，
主库486项及660-case进程故障矩阵均通过。production构建已启动，后续SDK/ABI/E2E尚未执行，
见[会话池组合记录](SESSION_POOL_TEST_VERIFICATION.md)。下文保留原`133511fb`失败，不回填为旧源码通过。

## 原始失败与修复边界

`target/verification/sparse-real-model-integration/workspace-recheck.log`保存`b436d9e2`默认并发完整回归失败：
主库481通过、2失败、5忽略；两项Memory TTL测试在创建Working Memory时expiry已经不在未来。
创建前分别冻结5,000 ms和500 ms的expiry，再进行多个真实耐久写入；这将不属于功能合同的夹具建立时限
引入分页/故障原子性测试。生产准入拒绝过期创建的逻辑未修改，失败原日志保留。

`engine/test_clock.rs`仅在`cfg(test)`存在：非Send/Sync、线程局部、单Guard、不可倒退、RAII清理。
普通库、daemon和production不含override；所有Instant/deadline、同步写盘、WAL、Storage、恢复与并发锁不变。
TTL测试保留原expiry偏移和所有原业务断言，在完成建立后显式推进业务时间到精确expiry；
并发worker各自安装相同时间，仍竞争真实同一数据库。新增到期创建/未来cutoff拒绝且head不变反例。
这些功能测试不提供真实TTL调度延迟、性能SLA或长稳证据。

## 当前执行

新链日志根为`target/verification/adr-0369/`，临时数据位于其持久`tmp/`，不复用原失败日志。
固定Rust 1.98.1及GCC `/usr/local/gcc-14.2.0`，原生主线`target`不与其他worktree共享；
ARM64交叉继续使用`/base-devp/rust-builder-linux-musl-14.2.0`。
格式、架构/工具链和正式文档门禁已退出0；全workspace严格Clippy通过（2分55秒）。
时钟隔离2项和TTL完整11项专项均退出0。默认并发完整workspace于02:31:20 UTC启动，
02:47:04 UTC退出101：`cognivium-client/tests/http_contract.rs:15`的六项测试均在
`TcpListener::bind("127.0.0.1:0")`收到`PermissionDenied / Operation not permitted`，尚未进入HTTP合同断言。
这是本次执行环境拒绝本地监听的证据，不是已证明的产品HTTP回归，也不能计为门禁通过。
`stages.log`与`workspace.log`保留该失败；失败后的production、SDK/C ABI、三组E2E及ARM64交叉未执行。

在取得沙箱外执行权限后，02:54:02 UTC以同一冻结源码、默认并发、固定工具链和持久数据根启动重检。
独立`permission-recheck-stages.log`及`permission-*.log`记录HTTP合同定向、完整workspace、
production全目标、五语言SDK/C ABI、三组E2E及ARM64交叉；不跳过HTTP用例、不放宽deadline或降低断言。
HTTP合同定向六项于02:54:23 UTC通过（0.15秒），完整workspace随后启动，于02:58:33 UTC退出101。
推理adapter 8项通过、1项失败：`queue_cap_deadline_and_unwind_release_are_exact`未在主线程观察到短暂排队状态。
该用例让等待者30 ms后超时，主线程却需要在该期限内捕捉queued=1；两者可能错过，见先行ADR-0370。
本轮production/SDK/C ABI/E2E/ARM64交叉均未执行；原始失败和权限重检日志完整保留。
任一阶段失败即停止后续，最终退出码才是通过证据；旧revision通过不能移记本次组合。

ADR-0368第八槽及ADR-0367真实模型HTTP仍在独立分支，不属于这次冻结源码。
原生ARM64、物理HDD、ADR-0361重复时延和24h/7d/30d门禁不因该测试修复关闭。
