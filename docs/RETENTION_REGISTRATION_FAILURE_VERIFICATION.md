# Retention公开登记/失败转换验证

- 日期2026-10-09；先行设计313bf88a / ADR-0436，补充设计96f95de0
- 生产实现fa4acb6e；后续至dc1de717仅测试变更，生产代码/合同不变
- 状态：已实现两项公开写与共通基础，取得下述专项L1/L2/strict/static/cross证据
- 分支feat/retention-runtime-spi，未合主线；完整产品execution_ready=false

## 实现与范围

control-api严格RawValue请求/不可变收据、runtime可选规范化SPI及父费owner、
Paged严格默认展开；Engine拆分identity/write/register/fail，短try-commit gate
复用原精确幂等、审计、WAL前Catalog/Storage准备。摘要采用长度分帧BLAKE3，
不把options展开成整数数组；generation/head由服务端分配，不接受外部proof。

追加retention.manage位28，不改旧位或legacy24。HTTP真实system身份先于输入
解析；原body cap、control读取池、父费用wire共享。原resources提交入口新增
可选deadline，三个既有调用传None；Storage prepare后、WAL前再次检查，WAL
开始后不以期限放弃apply。原持久格式、默认策略/并发及资源限额不变。

只登记Building或显式标Failed，不开放build、Ready、激活/回滚/追平/回收/
scrub和SDK/MCP管理写；[使用说明](RETENTION_REGISTRATION_FAILURE.md)明确边界。

## 原反例、失败及实际终态

证据根均在本分支target/verification，保留runner、命令、Cargo JSON、完整
stdout/stderr、实际程序SHA/归档和源码摘要；各链运行期间HEAD/输入冻结。

| 候选 / 证据根 | handle / UTC终态 | 实际结果 |
|---|---|---|
| f516a8c6 / adr-0436.baseline.qla1qT3O | 35421 / 10:50:01 exit101 | 编译成功，真实POST登记405而非200 |
| fa4acb6e / adr-0436.iteration.ow6oWXjP | 50633 / 11:06:56 exit101 | 测试访问Engine私有state编译失败；改为公共audit接口，不开放封装 |
| f8f34813 / adr-0436.positive.QaEtM5j7 | 35347 / 11:09:39 exit101 | 原登记反例通过；native11成功/1错误码期望失配 |
| c50ab5af / adr-0436.consumer-completion.0iPKJ8PK | 15549 / 11:12:22 exit101 | 原配额失败精确补验通过；HTTP4成功/1测试凭据不足8字节 |
| 39bc0f03 / adr-0436.l2.4dv2mRIT | 8970 / 11:22:07 exit101 | 原HTTP失败、全部所选L2通过；daemon监听被沙箱EPERM拒绝 |
| 同39bc0f03 / adr-0436.process-completion.5nhXp4vf | 60678 / 11:24:34 exit0 | 获准本机沙箱外补验实际进程及未执行strict/static/原cross |
| dc1de717 / adr-0436.boundaries.jyr9lQs0 | 9758 / 11:27:42 exit0 | 新增3精确边界、对应strict/fmt/架构/原cross通过 |

配额实际既有错误码为RETENTION_CATALOG_LIMIT_EXCEEDED，非测试初写的
RETENTION_CATALOG_QUOTA；API key原合同最少8字节，后续仅修测试凭据。
保留全部失败，不改生产行为来迎合错误期望。沙箱监听失败在产品执行前，
同源码、同Cargo JSON绑定程序和原参数补验，无云服务器、无隐式换服务。

## 去重有效覆盖

| 范围 | 成功用例 | 测试程序wall（秒） |
|---|---:|---:|
| control-api全部 / runtime全部 / Paged工厂 | 7 / 16 / 7 | 0.00 / 0.00 / 0.01 |
| Catalog全部 / Storage publication / WAL全部普通测试 | 81 / 5 / 46 | 0.06 / 122.04 / 90.99 |
| 新native写 / 新HTTP写 / 实际daemon写E2E | 14 / 7 / 1 | 分段，见各具名输出 / 7.88进程 |
| 原Engine读取 / Catalog / runtime | 5 / 29 / 15 | 0.68 / 7.55 / 13.03 |
| Engine recovery / backup / index幂等 | 13 / 2 / 1 | 19.35 / 0.18 / 0.21 |
| feedback / consolidation / deletion | 3 / 6 / 11 | 4.90 / 15.75 / 0.00 |
| Engine publication / WAL | 3 / 5 | 8.39 / 27.90 |
| HTTP原读取 / static-key权限 | 7 / 9 | 1.70 / 0.00 |

共293不同用例有效成功：新增32（DTO4、规范化SPI4、Paged2、native14、HTTP7、
实际进程1），相关261。L1不与包含它的L2重复相加；失败轮中的有效用例按精确
testpath去重。原输出10项ignored，其中新增write daemon显式补验，余9未执行
且不计成功：四项CPU/性能、原Catalog CLI进程及四项读取/客户端/MCP进程。

覆盖默认/重排等价、严格字段/对象/整数/长度/版本/注入、规范输出capacity/
幂等/父身份漂移/error/unwind退款；真实head及递增代号、审计实际subject、
无新制品/Active、空head、同key在Failed/Reclaimed及checkpoint/tail/restart/
backup后原generation/state/commit/trace，语义及三类身份漂移409。

busy、过期、原共享池压力、无效选项/布局、Building配额拒绝均保持WAL/
Storage/head/audit/receipt及文件摘要；拒绝后同key仍可成功。Ready失败测试
使用既有真实Catalog/制品逻辑夹具，明确不冒充完整Paged Ready编排。
public WAL HeaderPartial错误证明fence/未提交退款；Installed完整frame错误
证明reopen恢复既有提交且同key不创建新代；原共享六提交路线矩阵继续通过。
新read-only测试连已存在收据也拒写；慢body20ms使1ms请求期限408，无提交，
同key可重新合法提交。HTTP证明最小权限/真实system先于非法输入、较小server
cap、精确wire头和最后Bytes owner费用。native receipt在Database drop后仍收费。

实际daemon以公开HTTP登记/fail/metadata/audit，所有普通角色/跨租户拒绝；
真实TERM、同数据目录重启、规范等价重放原收据后head仍3，再公共verify通过。
不以仅in-process Router或私有Catalog插入冒充该E2E。

## 调度、身份与环境

开发L1逐失败收敛，再执行一次所选L2消费者矩阵；测试修正仅补原失败和剩余
未执行项。最后仅测试追加3项，用精确L1及对应严格检查，不重跑Storage/WAL
矩阵、全workspace/production/SDK/MCP。L2 runner的历史`.l1`标签不改变其实际
全crate/模块范围，以上按inventory及真正执行记录分层。

root构建wall按轮为失败11.037、正向36.043、夹具38.080、L2 35.041、边界
35.042秒；实际daemon31.053秒。两次小夹具修正仍需重新编译大型root target，
并不宣称已消除这部分成本。Storage122.04秒和WAL90.99秒是原故障矩阵执行，
非性能测量。strict组件4.037秒、root all/default各14.038秒；边界追加后
对应strict12.048/11.039秒。两次原cross16.038/10.041秒，各有终态。

| 实际程序 | SHA-256 |
|---|---|
| 首正向Engine | 6df5a8a91faa5731f7d60fd0ccba1780e42de92b6cf5a3d8a0b358e307ee7f23 |
| 稳定L2 Engine | 6ee495b165fc3d0da9b2586cc879f4846519902cab6dbcccf28103c0af4220b2 |
| 实际daemon | f1f01cbbf047cbc50a97ec550ce4b97951ac7eb0dfdba882154bc2d818b82762 |
| 追加边界Engine | d49cc637a42b2f214a95128123affebfa577d80feec29c6a34233be385f873d5 |

其他六组件程序绑定见L2 artifacts.sha256。fa4acb6e→dc1de717精确diff仅五个
测试文件；组件及daemon生产源码不变，测试失效范围独立记录，非拼接完整L3。
格式、3000行/模块依赖架构、正式文档、鉴权及OpenAPI严格schema检查通过。

Rust1.98.1(48a229ceaefd4985c50990b14116b6d856af0985)/LLVM22.1.8；GCC
/usr/local/gcc-14.2.0及原/base-devp/rust-builder-linux-musl-14.2.0脚本，
jobs2、incremental0、8GiB容量保护。测试/TMPDIR位于持久ext4/dev/sdd1共享
Virtual Disk，不是物理HDD认证。未使用云服务器、未专门清盘，用户主目录
.gitignore摘要仍0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

## 开放项与下一步

2026-10-09后续ADR-0438已用三真实原生入口精确暂停，补齐下述prepare后到期
缺口，并完成原生Ready WAL20/进程33矩阵，见[验证](RETENTION_BUILD_READY_VERIFICATION.md)。
该后续单元默认并发L2仍有原期限失败、HTTP build未开放；不追溯改写本次结果，
也不将其泛化为register/fail全部WAL/信号组合均已完成。

本单元不证明Storage prepare刚完成时精准过期的暂停注入场景，也未补全所有
WAL panic/进程信号组合；代码有最后期限检查，现有到期及故障证据不能替代
这些具体交错，应纳入后续公共提交/Ready故障矩阵。完整build/Ready单permit/
短gate、激活/回滚/追平/回收/scrub、长稳窗口预检、五SDK/MCP管理写仍待交付。
原主线1ms/Retired间歇根因、新组合L3/production、双原生/互换、物理HDD、
30对性能/RSS/P99、断电/安全/fuzz/长稳等原硬门禁不变，未发布/未合主线。
