# 文件系统容量单样本观测验证

- 日期：2026-10-08（日志UTC）
- 先行设计：e25f6f7c，ADR-0402；实现4a2ab512
- 状态：220项专项、严格Clippy、固定ARM64交叉及静态/工具门禁通过；新完整组合待验

## 原失败和实现

3dc95d0c的software.FZQxelF0于04:10:48 UTC退出101；resource-governor组件66通过、
1失败、4忽略，主库及后续production/SDK/E2E未执行。旧夹具要求两个独立statvfs
的free bytes相等；实际144834453504与144834449408相差4096。原完整日志、stage/
runner真实终态101和原源码/Cargo产物证明保留，不以ADR-0400专项覆盖它。

现使用唯一capacity_from_blocks计算同一样本的f_bavail×f_frsize，checked乘法和
零unit失败关闭；公开API仍每次读取真实statvfs，未缓存或重试到相等。合法0剩余空间
仍返回0，容量拒绝由原设备reservation/emergency和8 GiB验收保护负责，没有放宽门槛。

纯转换覆盖精确151552字节、非二次幂unit、合法0空间、u64边界、跨样本允许变化、
零unit/乘法溢出原DEVICE_CAPACITY_OBSERVATION及非retryable分类。真实持久目录
分别执行两个公开API，检查本次容量/分配单位及两条absent path拒绝，不跨采样比较。
原真实设备容量精准边界、共享预留、拒绝/并发/释放测试继续全量运行。

## 实际源码与产物

证据：target/verification/adr-0402/checked.bVVze0oc/，持久ext4，不是tmpfs或物理HDD。
受测e25f6f7c加filesystem.rs工作区patch，随后原样提交4a2ab512；head、dirty、完整
tracked patch和源码SHA、各stage命令/stdout/stderr、Cargo JSON及实际产物SHA保留。
每阶段前后检查源码；提交前源码及各阶段产物SHA全部复核通过，用户.gitignore不提交。

| 范围 | 结果 |
|---|---|
| 完整制品组件 | 79通过、3忽略；33.08秒 |
| 完整resource-governor组件 | 69通过、4忽略；1.01秒，包含原失败与两个纯边界测试 |
| Engine/API retention | 31通过；6.22秒 |
| Engine资源治理 | 22通过；2.01秒 |
| 制品 / provider内存 | 7 / 4通过；1.50 / 1.01秒 |
| 持久索引生命周期 / 幂等 | 7 / 1通过；3.42 / 0.24秒 |
| 全workspace全目标全特性严格Clippy | 05:15:37 UTC退出0 |
| 原GCC14.2.0 ARM64交叉 | 05:16:17 UTC退出0，非原生ARM64 |
| fmt / 3000行架构 / 正式文档 / gate-tools | 全部退出0 |

148项组件和72项不重复Engine/API专项，共220；7项显式忽略不计通过。
05:16:29 UTC COMPLETE / TERMINAL exit=0。耗时仅功能运行时间，不是性能消融。
Rust1.98.1、GCC14.2.0、原ARM64 musl链、独占target、jobs2及持久TMPDIR/8 GiB保护不变。

实际测试程序SHA256：

- artifact：c061f9a5fcd8e021f9a0c48a028227399081271eb73a9b0b9bfd050053e487d0。
- resource-governor：c0a3aeacde8c768225689c69fef3bdbb8a6dccf40b8d6402dbb0fc1d4b778397。
- Engine：427565acdff4957a7e83e8c739ed4c60f8dfaf80dc40ee3edba4c291303e2ce8。

## 未关闭范围

新完整workspace、production、五SDK/C ABI/MCP及全部E2E另冻结重验；220项不代表
这条完整链已经通过。ADR-0401候选打开随后通过独立230项专项并随0149b599合入；
其原组件/Engine夹具失败与同一分页产物的deadline拒绝分别保留，不与本轮220项
相加冒充整链，新组合按INTEGRATION_0401冻结完整重验。
公开Retention生命周期、shared lease/Ready恢复/历史预算、有界隔离树、真实模型/
质量/RSS/P99、配对性能、原生双架构/互换、物理HDD/断电、安全及24h/7d/30d长稳
仍未关闭；完整原始功能目标不变，production-complete execution_ready=false。
