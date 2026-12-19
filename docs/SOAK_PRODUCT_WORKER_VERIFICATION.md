# 根长稳命令与 Core Durable Worker 验证记录

日期：2026-10-01
状态：Core Durable纵向切片及软件故障恢复矩阵完成；完整production长稳认证仍为Partial

## 已关闭的合同

- 根`cognivium-soak`提供`init/run/inspect/worker/report`；supervisor持有唯一控制写锁但不打开Database，每窗口由独立worker进程
  打开、恢复、执行并退出。
- CLI、路径与介质、运行时配置摘要、profile、稳定身份、oracle、资源、backup/restore、可恢复代际、故障适配、worker和
  supervisor分属独立模块；所有生产文件与测试驱动均低于3000行门禁。
- 控制/Database/backup/restore四根要求绝对规范、逐段无symlink且两两不重叠。非Smoke拒绝`/tmp`、`/dev/shm`、tmpfs/ramfs；
  Smoke明确输出`volatile_test_only`且永不认证。
- worker在supervisor持锁时通过`WorkerControlIdentity`无锁双读不可变plan/workload/owner；请求再由
  `PublishedWorkerRequest`验证控制根归属、规范最终名、0600普通文件、精确长度和payload身份。
- `core-durable@1.0`冻结并真实执行多tenant ingest、同key重放、current query、固定旧snapshot query、Strict retrieval、
  checkpoint、Full verify、backup、verified seed及恢复库独占/只读重开；未实现的Memory/Graph/index/fault cadence必须为零。
- 稳定业务身份不含attempt或墙钟。真实worker完成业务但收据丢失时，下一attempt允许物理head处于本窗口可证明范围，逐项检查
  replay和精确commit sequence后收敛，不重复逻辑对象。
- stdout成功路径恰好为13,312字节收据，其中三类直方图由共享协议codec编码；stderr、绝对deadline、进程组TERM/KILL/wait和请求持久恢复复用通用Process executor。
- resource observation使用进程HWM、受限递归目录字节和`/proc/self/io`差分；缺少可靠leaf设备计数时physical字段固定为零，
  不复制backend值冒充物理I/O。

## 自动化证据

针对性测试：

```text
cargo test -p cognivium-soak-certification
61 passed; 0 failed; 2 ignored performance profiles

cargo test -p cognivium-soak-process
14 passed; 0 failed

cargo test --bin cognivium-soak
12 passed; 0 failed; 1 ignored performance profile

cargo test --test soak_product_process -- --nocapture
2 passed; 0 failed

cargo test --locked --test soak_business_fault_process --features fault-injection -- --test-threads=1
13 passed; 0 failed; 660 formal process recovery cases

cargo clippy --bin cognivium-soak --test soak_product_process -- -D warnings
passed

./scripts/check-arm64-cross.sh
passed; full workspace/all targets/all features, GCC 14.2.0 AArch64 C toolchain
```

三窗口E2E位于workspace持久目录而非`/tmp`：

```text
mount: ${TEST_BLOCK_DEVICE}, ext4
device model: Virtual Disk
events: 3
database head: 0 -> 2 -> 4 -> 6
operations: ingest=6, query(current+retrieval)=6, historical=3,
            checkpoint=3, verify=3, backup=1, restore=1, process_restart=3
diagnostics: 0
operation latency samples: query=9, write=6, maintenance=8
decision: SmokeOnly; certified=false
```

第二项进程E2E用规范可执行包装器运行真实worker、丢弃其完整收据并以exit 23退出。supervisor提交attempt 1诊断；恢复运行的
attempt 2重放两个已提交稳定ingest，形成一个成功事件，最终head为2、observation/claim不重复。该路径证明的是“完整业务提交后
收据丢失”恢复。

ADR-0349随后以真实supervisor/worker关闭部分ingest、checkpoint、backup和restore的业务完成边界与全部下层持久边界：
25个业务、465个首occurrence下层及170个中间/末次重复边界场景分别覆盖Error、panic、独立`Exit(86)`、SIGTERM和
SIGKILL，共660个进程恢复场景。backup/restore现使用确定性私有staging、受限清理、完整验证、no-replace rename、
父目录sync和最终路径复核；最终代际永不覆盖或删除。精确证据见[业务持久边界验证记录](SOAK_BUSINESS_BOUNDARY_VERIFICATION.md)。

## 未关闭门禁

- `core-durable@1.0`有意只允许Smoke。Memory、GraphRAG、index build/activate/catch-up/reclaim、retention、容量拒绝、
  credential轮换和受控fault必须进入后续完整production profile；
- 最终只读`report`、环境证据与封存已由ADR-0345交付，三类逐操作延迟由ADR-0346交付，双槽加速状态及其发布退出矩阵由ADR-0347/0348交付，业务持久边界软件矩阵由ADR-0349交付；制品签名和跨报告正式认证发布流程仍开放；
- 原生x86-64与ARM64长时间运行和相同计划的互操作；
- 可证明为真实旋转介质的独占物理HDD cold/warm/mixed与前台/维护干扰分布；
- 真实24小时、7天和30天运行。短Smoke、交叉编译或Virtual Disk不得升级为这些等级。
