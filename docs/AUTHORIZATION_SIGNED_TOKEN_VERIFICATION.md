# 短期签名能力令牌：内核和provider验证记录

- 日期：2026-10-14；设计：ADR-0507，先行提交`1f781bb3`。
- 首个内核提交`4990d079`；本记录随provider及内核加固候选提交。
- 状态：核心与provider局部验证通过；相关API组合有失败，完整L2与产品就绪均未通过。

## 实现与范围

独立`cognivium-auth-token`处理严格有界JSON/JWS/JWK、编译期算法注册表、受信issuer/
audience、时间、撤销水位与能力约束。JSON深度和节点数在解码过程中执行；重复和转义重复
成员拒绝。RSA模数按实际位数校验，指数限制为backend支持的奇数3～2^33-1。

API `SignedTokenProvider`映射已知action/domain，默认4,096项、16分片直接映射成功缓存及
64个无排队验签permit。缓存只持BLAKE3索引与有界`Arc`结果，锁中不深拷贝claims，过期项
不能复活；命中重新检查时间/约束，并绑定完整trust摘要和generation。共享指标sink跨新旧
provider租约累计，通过reload wrapper导出低基数计数。构造器尚未接入daemon信任文件，
HTTP凭证长度和SDK审批长度的统一接线将在下一步骤完成。

生产代码、测试和fuzz target分模块；所有新增文件远低于3,000行。RSA测试密钥是本项目生成
并明确公开的测试资产，禁止实际部署使用。测试改用现有验签backend签发，删除新增RSA测试
库及其依赖，未为安全公告配置例外。

## 已执行证据

本机x86-64、Rust1.98.1、GCC `/usr/local/gcc-14.2.0`，持久盘
`TMPDIR=$PWD/.test-tmp`；编译固定`CC/CXX/AR/RANLIB`，`CCACHE_DISABLE=1`、nice15、jobs2。

| 验证 | 实际结果 | 证明范围 |
| --- | --- | --- |
| auth-token all-features单测 | 19通过/0失败/0ignored；最后执行0.02秒，编译20.47秒 | 三算法有效/位翻转/错kid、混淆、严格编码、RSA整数、重复JSON与预算、claims、撤销、缓存快照绑定和脱敏 |
| signed provider合同 | 11项通过，包含在下述API组合141通过内 | 生产Ed25519接入、cache oracle/过期/容量、失败不缓存、permit饱和、锁中毒、摘要、跨代共享指标 |
| API组合，默认harness并发 | 141通过/5失败/26ignored；编译3分04秒，执行435.70秒，退出101 | 静态授权、轮换、原有路由授权与新provider；有失败，不能记作L2通过 |
| 核心与root strict Clippy | 通过 | 核心all-targets/all-features；root lib/tests all-features，最后增量15.85秒。初次测试夹具Clippy写法失败后仅修固定切片写法并重验 |
| 规定ARM64全workspace检查 | 通过，首次1分59秒、最终增量13.61秒 | 原脚本、GCC14.2.0、aarch64-unknown-linux-gnu、locked/offline/all-targets/all-features；不是ARM64原生执行 |

组合harness为`target/debug/deps/cogniviumdb-f34448acc16222c7`，SHA-256：
`a006d61c861de728fc872585b0f8581ba36b08a2f9f55c5804faf01d74d56618`。
该harness对应RSA指数/audience最后加固前的候选；最终核心19项另行执行，静态授权与provider
源码在组合后未改。两次证据范围不能混写成最终完整L2。

完整核心19项通过后，资源域拒绝原因对齐既有`ConstraintDenied`语义；仅重测该核心合同
通过并重验strict/交叉检查，没有为这个局部变化重跑API组合。其他核心合同的成功证据与
这一局部结果按源码差异复用，不重复累加为新增case。架构门禁新增auth-token的safe-core
与依赖方向约束，禁止验证内核依赖HTTP/应用层。

## 保留失败与下一诊断

组合的以下五项失败：

1. `api::retention::tests::build::actual_http_registered_generation_builds_ready_and_replays_original_receipt`
2. `api::retention::tests::build::build_missing_state_and_semantic_drift_never_replace_original_ready`
3. `api::retention::tests::build::build_physical_failure_retains_observation_and_last_wire_owner`
4. `api::retention::tests::build::scheduling::queued_build_keeps_absolute_deadline_and_finite_admission_after_abort`
5. `api::retention::tests::build::scheduling::actual_storage_prepared_worker_does_not_block_executor_and_survives_caller_abort`

前四项在共用JSON成功断言处收到408、期望200；第五项存储prepared观察线程在原30秒期限
超时，外层收到RecvError。测试使用原静态key fixture；当前输出尚未提供408的完整阶段、
错误码及I/O进度，不能据此推断具体根因或归因于签名provider。

保持同一harness，仅第2项做一次`--exact --nocapture`诊断：2.25秒通过。隔离成功只说明
组合条件值得继续调查，不能关闭原失败。未修改产品deadline、资源帽、harness默认并发或
样本数，未重复整个172项组合。下一次复现先补充有限、脱敏的HTTP错误进度观测，取得
原因后按影响范围修复与回归。

## 依赖审计与开放门禁

固定cargo-audit0.22.2、现有1269条本地公告库的no-fetch检查：新增RSA依赖移除后，不再
报告本次引入的安全公告。根lock仍因既有tokenizer依赖链中的`paste1.0.15`维护公告
`RUSTSEC-2024-0436`使deny-warnings失败；不得把它记为全依赖审计通过。独立fuzz lock在
同公告库扫描未发现公告；沙箱无法打开全局index锁的提示另行保留，尚未取得在线刷新证据。

daemon provider-neutral source与多行JSON私有文件合同、热更新、HTTP/五语言SDK/MCP
16KiB主/审批凭证、签名双审批、生产daemon E2E、算法延迟/吞吐/内存基准、coverage-guided
campaign、双原生持续运行与完整L3仍开放。远程OIDC、TLS/mTLS和其余原始安全要求仍各自
按计划推进。`software_l3_pass=false`、`execution_ready=false`。
