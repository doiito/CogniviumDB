# 长稳Process Executor验证记录

## 结论

ADR-0343定义的通用进程执行边界已经由独立safe Rust `cognivium-soak-process`实现。它关闭了耐久请求、常量内存pipe采集、
进程组deadline和typed失败的软件合同。ADR-0344已用它接通根`cognivium-soak`、真实Database worker和多窗口持久ext4业务E2E，
但该短Smoke不是原生双架构、物理HDD或长期认证。

## 已验证范围

- 配置要求规范绝对真实可执行文件，限制参数/环境名称/时间/输出上限；Debug不包含参数正文或环境值。
- 子进程不经过shell拼接，`env_clear`后只继承allowlist，stdin为null，请求只以`--soak-request <absolute path>`传递。
- `state/requests`目录为0700、最终请求为0600；固定名称、512字节wire、semantic identity、总记录和总字节均受plan约束。
- 发布执行create-new pending、完整写入、文件sync、精确回读、hard-link no-replace、目录sync、pending删除和再次目录sync。
- 重启复用同sequence/attempt的原始请求时间与digest；完整pending完成发布，截断/坏校验的未发布pending可重建，损坏final、
  未知成员及符号链接零删除失败关闭。
- stdout/stderr都设置为非阻塞，单一监督循环交替排空；当前收据只占固定13,312字节且容量来自共享协议常量，stderr只hash有界前缀并记录总观察量和截断位。
- worker创建独立进程组；绝对deadline转换一次为单调deadline，先TERM、grace后KILL，退出后后代持pipe也受独立drain grace限制，
  最终执行wait并投影exit/signal/timeout事实。
- runner再次验证executor实际返回的耐久请求；除issue/deadline外的身份必须相同，实际issue不得晚于提议。
- `PublishedWorkerRequest`在worker侧独立验证控制根、`state/requests`父目录、规范最终文件名、普通文件/0600/固定长度及请求身份，
  阻断伪造argv、目录逃逸和symlink替换后再打开Database。

## 自动验证

```text
cargo test -p cognivium-soak-certification
61 passed; 0 failed; 2 ignored performance profiles

cargo test -p cognivium-soak-process
14 passed; 0 failed

cargo test --bin cognivium-soak
8 passed; 0 failed; 1 ignored performance profile

cargo test --test soak_product_process -- --nocapture
2 passed; 0 failed

cargo clippy -p cognivium-soak-certification --all-targets --all-features -- -D warnings
passed

cargo clippy -p cognivium-soak-process --all-targets --all-features -- -D warnings
passed

cargo clippy --workspace --all-targets --all-features -- -D warnings
passed

cargo build --locked --workspace --all-targets --all-features --profile production
passed

cargo test --workspace --all-targets --all-features
passed; no failures (opt-in physical-media/native-interchange tests remain ignored by their explicit gates)

./scripts/check-arm64-cross.sh
passed; full workspace/all targets/all features

./scripts/check-architecture.sh
ARCHITECTURE PASS

./scripts/check-formal-docs.sh
FORMAL REFERENCE PASS
```

14项进程/持久测试覆盖：精确、短、尾随、损坏和无限stdout；stderr越界；exit code与signal；spawn失败；启动前过期；忽略
TERM直到KILL；孙进程继承pipe；环境清除与正向allowlist；stdin EOF；请求argv；首次发布、重启复用、完整/截断pending、容量少一、
损坏final、未知成员和符号链接；worker侧另覆盖请求控制根归属、逃逸与symlink拒绝。crate测试临时目录只用于功能故障矩阵，
不是持久盘或HDD性能结果。根进程E2E位于workspace持久ext4，仍仅证明Virtual Disk上的功能恢复。

ARM64交叉命令使用固定GCC 14.2.0 AArch64 C工具链，且不关闭NEON编译路径；它不能替代原生ARM64进程组、wire golden、
NEON运行时差分、RSS或性能执行。

## 开放门禁

- 最终只读`report`及可合并逐操作延迟已由ADR-0345/0346交付；现有`core-durable@1.0`真实Database适配器仍有意只允许Smoke；
- 完整production profile的Memory/Graph/index/retention/capacity/credential/fault工作负载及其收据oracle；
- worker的部分ingest及checkpoint/backup/restore业务与下层持久边界软件故障矩阵已由ADR-0349关闭；硬件断电仍开放；
- 双槽加速状态和控制目录长期扫描成本已由ADR-0347关闭，状态发布逐边界Error/panic/独立进程退出矩阵已由ADR-0348关闭；
- 原生x86-64/ARM64、物理HDD/NVMe、near-full/ENOSPC、资源漂移、24小时/7天/30天认证。
