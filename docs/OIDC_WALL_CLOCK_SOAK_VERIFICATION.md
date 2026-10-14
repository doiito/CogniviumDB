# OIDC 真实墙钟故障长稳验证

## 结论

ADR-0514 的模块化 harness、production runner、陈旧 cache 启动闭锁修复和短时真实墙钟 smoke 已实现并通过。
当前结论是 **scoped clean-commit smoke passed**，不是发布认证：已有 run 绑定 clean `e3b0f164`，持续 120 秒；
x86-64 与 ARM64 各自不少于 24 小时的 clean-commit 原生运行仍为硬门禁，任何交叉编译、虚拟时间或中断结果
均不能替代。

## 实现范围

- `cognivium-oidc-jwks` 将 cache 恢复显式分类为 fresh/stale；stale 值被不透明类型封装，只能交给 unavailable
  authorizer 启动路径，普通 `restore` 仍然拒绝陈旧材料。
- daemon 可从完整、策略匹配且无墙钟回拨的陈旧 cache 构造失败关闭控制器；监听启动后授权/readiness 为 503、
  liveness 为 200，并立即使用既有后台刷新循环恢复。损坏、策略不匹配或回拨仍拒绝启动。
- 共通测试模块统一 TLS 1.3 IdP、production daemon 生命周期、探针、token/配置和私有文件发布；原 E2E 只保留
  场景编排与业务断言。
- 长稳状态机覆盖 bootstrap、304、fresh outage、stale close、failed-closed hold、stale restart、recovery、
  key overlap、key retirement 和 stable；每轮同时等待新的 304、refresh success 与 cache publication，防止在
  慢盘 fsync 尚未完成时注入故障；unknown `kid` 不得引起远端 fetch。
- 证据控制面使用冻结 `PLAN.json`、有界摘要链 segment、create-new/no-replace、文件与目录同步、只读重聚合、
  最终报告延迟发布和失败 checkpoint；最终聚合会重读并复核冻结计划，未知字段失败关闭；cache 文件名、长度和
  BLAKE3 在故障窗口逐字节绑定。
- 资源采样绑定进程 start ticks，采集 RSS/HWM、FD、线程、CPU 和 `/proc/io`；同时关联单调时间、UTC 和 uptime，
  连续 30 分钟以上的进程段还会执行排除暖机后的 RSS 线性漂移门禁；首轮后将重启限制为每小时一次，防止高频
  重启掩盖泄漏，并对日志、证据与诊断执行秘密标记扫描。
- certification 测试进程独立复核 Git revision/tree/clean 状态、Rust 1.98.1、GCC 14.2.0 和原生目标，不能靠
  手工构造环境变量把 smoke 升级为认证。

## 已执行验证

| 门禁 | 结果 | 说明 |
|---|---:|---|
| OIDC cache 与 daemon 定向单元测试 | PASS | fresh/stale 分类、stale unavailable seed、刷新恢复及既有安全负例通过 |
| `oidc_authorization_e2e` | 2/2 PASS | 真实 TLS、304、轮换、陈旧闭锁、恢复、重启与秘密扫描，44.42 秒 |
| `oidc_failure_soak` 非 ignored 测试 | 14/14 PASS | 计划不可升级、编译器目标、轮换/重启节奏、摘要损坏/未知字段、RSS趋势、时间/资源解析、cache摘要、私有树、分位数和秘密扫描 |
| focused strict Clippy | PASS | `cognivium-oidc-jwks` 与 `cogniviumdb --tests`，`-D warnings` |
| 120 秒 production smoke | PASS / non-certified | clean `e3b0f164`、x86-64、持久 ext 系文件系统、1 个完整周期、3 段、129 样本 |

## Smoke 证据

可提交的脱敏摘要位于
[`evidence/oidc-wall-clock-soak-0514-smoke.json`](evidence/oidc-wall-clock-soak-0514-smoke.json)。
原始 `FINAL.json` SHA-256 为
`848e662e03e4e064a6a361f9756c8a2e25f65ec7331c4d6d574dde649bc302e2`；它保留在 ignored 的本地持久测试目录，
不作为认证制品提交。

本次 smoke 的关键结果：

- 十个规定阶段样本数依次为 bootstrap 1、conditional 32、outage fresh 44、outage stale 2、failed-closed
  hold 4、restart stale 1、recovery 1、key overlap 1、key retired 1、stable 42；
- 授权延迟 P99/最大值为 1.0793/1.1129 毫秒，readiness 为 0.4042/0.4472 毫秒，liveness 为
  0.2919/0.2995 毫秒；
- 上游最终累计 discovery 6、JWKS 6、不可用响应 21；
- 两个进程段峰值 RSS 分别为 23,695,360 和 23,126,016 字节；FD 峰值 15，线程峰值 34；短时段均明确记录
  `rss_trend_assessment=insufficient_duration`，未冒充长期趋势通过；
- cache 不变、状态码集合、重启、恢复、换钥、请求上界、资源和秘密扫描硬断言全部通过。

## 尚未关闭的门禁

- 原生 x86-64 clean commit 不少于 24 小时认证；
- 同一源码和计划的原生 ARM64 不少于 24 小时认证；
- ARM64 workspace 交叉编译只证明构建可移植性，不替代原生运行；
- 完整 L3、物理 HDD 和其他系统级长期门禁仍按各自计划独立执行。
