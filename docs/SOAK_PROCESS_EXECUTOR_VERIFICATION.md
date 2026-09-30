# 长稳Process Executor验证记录

## 结论

ADR-0343定义的通用进程执行边界已经由独立safe Rust `cognivium-soak-process`实现。它关闭了耐久请求、常量内存pipe采集、
进程组deadline和typed失败的软件合同，但不是实际Database长稳证书：根`cognivium-soak`命令、真实worker、多窗口持久盘业务
E2E、原生ARM64运行和物理HDD长期证据仍保持开放。

## 已验证范围

- 配置要求规范绝对真实可执行文件，限制参数/环境名称/时间/输出上限；Debug不包含参数正文或环境值。
- 子进程不经过shell拼接，`env_clear`后只继承allowlist，stdin为null，请求只以`--soak-request <absolute path>`传递。
- `state/requests`目录为0700、最终请求为0600；固定名称、512字节wire、semantic identity、总记录和总字节均受plan约束。
- 发布执行create-new pending、完整写入、文件sync、精确回读、hard-link no-replace、目录sync、pending删除和再次目录sync。
- 重启复用同sequence/attempt的原始请求时间与digest；完整pending完成发布，截断/坏校验的未发布pending可重建，损坏final、
  未知成员及符号链接零删除失败关闭。
- stdout/stderr都设置为非阻塞，单一监督循环交替排空；收据只占固定768字节，stderr只hash有界前缀并记录总观察量和截断位。
- worker创建独立进程组；绝对deadline转换一次为单调deadline，先TERM、grace后KILL，退出后后代持pipe也受独立drain grace限制，
  最终执行wait并投影exit/signal/timeout事实。
- runner再次验证executor实际返回的耐久请求；除issue/deadline外的身份必须相同，实际issue不得晚于提议。

## 自动验证

```text
cargo test -p cognivium-soak-certification
37 passed; 0 failed

cargo test -p cognivium-soak-process
13 passed; 0 failed

cargo clippy -p cognivium-soak-certification --all-targets --all-features -- -D warnings
passed

cargo clippy -p cognivium-soak-process --all-targets --all-features -- -D warnings
passed

cargo clippy --workspace --all-targets --all-features -- -D warnings
passed

cargo build --workspace --all-targets --all-features --profile production
passed

cargo test --workspace --all-targets --all-features
passed; no failures (opt-in physical-media/native-interchange tests remain ignored by their explicit gates)

cargo check -p cognivium-soak-process --all-targets \
  --target aarch64-unknown-linux-gnu --features blake3/no_neon
passed

./scripts/check-architecture.sh
ARCHITECTURE PASS

./scripts/check-formal-docs.sh
FORMAL REFERENCE PASS
```

13项进程/持久测试覆盖：精确、短、尾随、损坏和无限stdout；stderr越界；exit code与signal；spawn失败；启动前过期；忽略
TERM直到KILL；孙进程继承pipe；环境清除与正向allowlist；stdin EOF；请求argv；首次发布、重启复用、完整/截断pending、容量少一、
损坏final、未知成员和符号链接。测试临时目录只用于功能故障矩阵，不是持久盘或HDD性能结果。

ARM64交叉命令因本机没有ARM C sysroot而仅对该次检查启用BLAKE3 portable路径；产品配置没有关闭NEON。该命令不能替代原生
ARM64进程组、wire golden、NEON、RSS或性能执行。

## 开放门禁

- 根`cognivium-soak init/run/worker/inspect/report`命令及真实Database单窗口adapter；
- 稳定业务幂等键，以及Knowledge/query/verify/checkpoint/backup/restore的收据oracle；
- worker在业务提交前后及checkpoint/backup/restore/收据发布各边界的独立进程kill矩阵；
- 非tmpfs持久盘至少三个重启窗口、最终只读报告、双槽加速状态和控制目录长期扫描成本；
- 原生x86-64/ARM64、物理HDD/NVMe、near-full/ENOSPC、资源漂移、24小时/7天/30天认证。
