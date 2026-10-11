# Paged Retention物理构建测试准入验证

- 日期：2026-10-12
- 设计：[ADR-0488](adr/0488-paged-retention-test-load-admission.md)
- 控制基线：`24aa2fb42122c70284a4d73c8d39a5ee0644d50d`
- 实现：`4c5849af1bdc7de68b5839be0001acf1609c00ed`
- 实现tree：`44064926216d864af7bfd13638e918694e0fd74d`
- 结论：test-only FIFO准入与相关L2通过；新完整L3尚未执行

## 实现边界

`retention-paged`仅在测试构建中引入共通`ConcurrencyGate`，固定容量1、
最大等待者64、最长等待600秒。RAII permit记录当前测试线程名、FIFO ticket、
竞争状态、active/waiting及历史峰值；释放后再输出快照。factory `Fixture`
在创建任何临时目录前取得permit，并把permit声明为最后字段，以保证物理资源
先销毁；独立factory、4项external、3项resident及持久publication测试均在
最外层取得permit。同一调用链没有嵌套取得。

新增依赖是dev-dependency；模块81行，相关最大文件536行。生产代码/API、
格式1.3、1秒注入期限、其他产品deadline、资源预算、故障样本、耐久同步、
默认libtest线程及ignored状态均未改变。

## 精确回归

实现后先按完整测试名、`--exact --nocapture`运行0487唯一失败项，不传
`--test-threads`。resident/external分别取得ticket 0/1并释放，peak active=1；
结果1通过/0失败、128过滤，harness 2.30秒。两轮仍使用原1秒期限并验证
`IO_OPERATION_DEADLINE`、source调用超过profile四次及债务恢复，未以扩大期限
换取绿色结果。

## 默认并发L2

唯一有效证据根为
`target/verification/adr-0488-implementation/retention-paged-02`。使用Rust/
Cargo 1.98.1、`/usr/local/gcc-14.2.0`、持久ext4 TMPDIR与既有持久target，执行
`cargo test -p cognivium-retention-paged -- --nocapture`；没有线程覆盖或测试
过滤。23:21:47～23:24:48 UTC退出0：

| harness | 通过 | 失败 | ignored | filtered | 时间 |
|---|---:|---:|---:|---:|---:|
| library | 129 | 0 | 0 | 0 | 181.18 s |
| logical API contract | 2 | 0 | 0 | 0 | 0.00 s |
| doc tests | 0 | 0 | 0 | 0 | 0.00 s |

stderr中admit/release各129条，ticket严格覆盖0～128，共35个唯一测试线程；
65次准入发生竞争，peak active只有1，peak waiting为31，且没有准入失败、
等待超时、队列满或释放快照错误。129大于测试线程数是因为故障矩阵在同一
测试内顺序创建多个独立物理fixture；每个fixture只取得一次并在资源销毁后
释放，不存在嵌套。

运行前I/O PSI full avg10/avg60为28.43%/17.12%，结束时为61.07%/60.68%；
最低可用空间206,170,095,616字节。即使共享盘压力上升，原1秒注入项仍在该次
默认并发全库通过。测试程序SHA-256为
`6977899c7b3eda6cf1e836876fd5b1afa06adb6b8d6d4c29f43cf957e8a4c5d3`。

stdout、stderr、源码manifest和证据manifest SHA-256依次为
`162fc83e23263761980059cd5b6a8ea86268380049607fdac5e756bd117add6c`、
`992d1acb79060cdf8a44b88f7e9cecd9031f083678b709c656c5f92441870d95`、
`adac2ae4f4f9016e729587abf81a75beae64fd042bb63547b3275dab88829c80`、
`561914ac8deb7c60fabf81c3a93115d74f7f33d7a0c187078f92e3fa624be6c0`。

第一次证据封装因本机不存在`/usr/bin/time`而在Cargo启动前退出127；该目录
`retention-paged-01`不计测试结果。随后删除这一非必要封装依赖，以新证据根
执行上面的唯一有效运行；没有删除、覆盖或拼接失败记录。

## 其余门禁与裁决

同一实现随后通过testkit 41/41、整仓
`clippy --workspace --all-targets --all-features -- -D warnings`、规定ARM64
GCC 14.2.0的locked/offline全工作区all-target/all-feature交叉检查，以及
架构/3000行、Rust 1.98.1、API授权和正式文档门禁。

因此`paged_retention_l2_pass=true`，0487暴露的test-only负载竞态在新候选上
关闭，可以先设计再执行一次全新的完整软件L3。该结果不把0487改成通过，也不
复用其已完成阶段；production、SDK、ABI、MCP、E2E、物理HDD、原生双架构、
性能、安全和长稳N门禁仍开放，`software_l3_pass=false`且
`execution_ready=false`。
