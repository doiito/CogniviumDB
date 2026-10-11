# ADR-0486新软件L3首次启动前置拒绝

- 本地日期：2026-10-12；UTC终态：2026-10-11 22:24:55
- 产品/测试候选：`17ee06f8821e5db0c32f4d6c5088bf0f7631079c`
- 控制HEAD：`e428cc5d5a9c1a9c79ba6d2b1693d8eef06ae5fd`
- 结论：启动时I/O PSI full avg10超出5%硬门禁，未进入L3测试阶段

唯一证据根为`target/verification/integration-0486/software.3cMwCm2F`；runner
SHA-256为
`48ea487277289cfdbcde73ed565e44077811c0d08c6ebf77f7926c8b0377389a`。
外部观察一度为full avg10/avg60 0/3.72%，但批准后的实际runner于
22:24:54 UTC启动时，冻结环境记录已变为13.84/3.44%。preflight要求二者
同时不高于5%，所以在打印成功摘要前退出1，22:24:55 UTC保存终态。

capacity guard最低可用211,108,904,960字节；Rust/Cargo 1.98.1、原生及ARM64
GCC 14.2.0、ext4、控制HEAD/tree、候选tree、非文档零差异和clean legacy
均核对无漂移。失败后同一检查下full avg10已回落，进一步说明是启动时条件
拒绝，不是静态身份错误。

双向loopback探针、fmt、architecture、formal、Clippy、测试编译/执行及全部
后续阶段均未执行，不能继承0485或资格运行成绩。stage journal、preflight
stderr、environment和终态manifest SHA-256分别为
`dba8e88c0ebd9caaf51215da0a3ad05a1ee68bb666ae733bb111ebbaf1aab76b`、
`2dd09a2807f9c6f9271582b1eaf51af4631a9cd069be3c87f50a2d873964fcea`、
`d2597e37d979ec67d4274aff621ab92ba3b47c75e4878e0bcfa4b50ccef7cdcb`、
`971242d34953831f9930e6d3e07a537a22450f35de1ba7bee0a9a58e531398ce`。

本轮真实结论为`software_l3_pass=false`、`execution_ready=false`。不重跑本
证据根，不放宽PSI。后续按
[ADR-0487](adr/0487-stable-pressure-admission-for-software-l3.md)让独立launcher
在同一获准进程内等待稳定窗口并立即`exec`新runner，避免外部观察与启动之间
的调度竞态。
