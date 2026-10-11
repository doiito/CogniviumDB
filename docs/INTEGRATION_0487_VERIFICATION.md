# ADR-0487稳定压力准入软件L3验证

- 本地日期：2026-10-12
- 产品/测试候选：`17ee06f8821e5db0c32f4d6c5088bf0f7631079c`
- 控制HEAD：`919effb9a091623f061d047dda5bbc926642455d`
- 结论：稳定准入成功；workspace实际执行1项test-only覆盖点失败，L3未通过

## 两层准入与冻结身份

launcher位于`target/verification/adr-0487-admission/admission.MZTYVHWX`，
SHA-256为
`c3f72a03509d984f7c1b02d22226700d50ba8f94fe496db9c97d11cb4e62b064`。
它从22:38:28 UTC开始，拒绝前三个不稳定样本；22:38:58起连续三次同时低于
5%，在22:39:18 UTC以full avg10/avg60 1.44/3.68%、可用
210,249,195,520字节完成准入，并在同一获准进程中立即`exec`新runner。

L3证据根为`target/verification/integration-0487/software.mMo7Hktz`，runner
SHA-256为
`6d032eced78c295dd6376454dfa235729b668838ab8dbc8a3976eecfa857d488`。
其独立preflight记录full avg10/avg60 2.99/3.89%、可用210,248,343,552字节；
双向loopback探针、fmt、architecture、formal-docs、gate-tools、严格Clippy及
全workspace/all-target/all-feature测试编译均退出0。源码/tree、Rust/Cargo
1.98.1、双GCC 14.2.0、ext4、legacy和8 GiB容量门禁均未漂移。

## 唯一失败

workspace默认并发于22:39:55 UTC开始，599.267秒后退出101。100个已结束
harness汇总为1,861通过/1失败/45忽略；这是失败前缀，不是完整workspace
通过数。失败harness为`cognivium-retention-paged`库：128通过/1失败/0忽略，
49.49秒。

失败测试
`factory::build_tests::recovery::actual_build_scope_expiry_keeps_debt_recoverable_without_extending_the_old_deadline`
先完成四表profile，再建立1秒原操作deadline；它期望publication replay进入
第5次source scan后主动等到原deadline过期。实际产品正确返回可重试
`IO_OPERATION_DEADLINE`，但`source.calls`仍为4，测试在
`recovery.rs:246`的`calls > 4`覆盖点断言失败。也就是说，组合调度/I/O使操作
在抵达注入点前已到期；没有出现错误成功、期限续期或数据一致性反例。

阶段结束后I/O PSI full avg10/avg60为17.40/33.14%，capacity guard最低可用
210,155,806,720字节。ARM64交叉、production、SDK/ABI/MCP、Retention客户端、
publication/legacy、八配置daemon及MCP E2E和final verify均未执行。

## 证据与裁决

workspace stdout、stderr、stage journal、source manifest和终态manifest的
SHA-256分别为
`222e10c0c016f947f79a9a9f111c60924fb4e4630c644f7571fd0d0976258c57`、
`95aee7f1b049987cea2eb713dbe92d012c287c6ce5bbf040a2397a7ad26c8b21`、
`018c8de9adecf0a2cc0e2ff7d50ec4540ac4d8d73aa8d162ef40d6223f561345`、
`c1f64da49be776c830a87a5e65366e6fb4acfd5c8dad62a1fdd238395cddaa36`、
`4fc358609ac79fdf9934a1c9cbd16dec8edd5a3171d37efe1d59a37d3891826b`。
launcher与runner终态manifest均校验通过。结构化摘要见
[integration-0487-failure.json](evidence/integration-0487-failure.json)。

不重跑本证据根，不放宽产品deadline，不把1,861项前缀或正确deadline错误拼成
L3通过。`software_l3_pass=false`、`execution_ready=false`。下一步按
[ADR-0488](adr/0488-paged-retention-test-load-admission.md)先用同一冻结程序开启
阶段trace隔离一次，再依据证据设计test-only负载准入。
