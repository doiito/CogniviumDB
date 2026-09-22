# ADR-0245：操作级I/O读写分类与只读准入围栏

- 状态：Partial（governed数据读写分类与只读准入已实现；全链路repair收据未完成）
- 日期：2026-09-22
- 关联：ADR-0238、0243

## 1. 问题

现有`IoRequest::Data`未编码读写方向。同一操作级账本的`completed_data_bytes`
无法解释为`backend_read_bytes`；只读Engine的上层写入门禁也不能阻止误接入的
governed writer在设备准入后才触盘。repair语义验证必须对这种错误失败关闭，
不能把无方向的请求默认当作读。

## 2. 接口与可复用性

在`IoRequest`上增加`IoDirection::{Unclassified, Read, Write}`。
保留`IoRequest::new`作为兼容的无方向构造器；`IoRequest::read/write`由标准
stream I/O、Storage和artifact的真实读写调用点显式使用。Metadata仍单独计次，
方向为`Unclassified`；其具体系统调用可能是open、stat、seek或sync，不能由此
推断为读取。

`GovernedWriter::flush`可能触发内层缓冲区写入，不能因没有显式字节参数就直接
下传；只读观测句柄必须在调用内层`flush`前失败关闭。普通观测/未观测句柄保持
原有flush语义，但其未知内部写入量不属于当前设备字节收据，repair不能使用此
writer作完整I/O证明。`into_inner`移交后不再受句柄管理，调用者负责独立围栏。

操作级账本另外记录已完成的read/write/unclassified字节；三者之和必须等于现有
`completed_data_bytes`（饱和上限除外）。`observe_read_operation`与普通观测句柄
共享同一设备调度域，但对Write和Unclassified数据请求在任何设备准入、文件I/O
前拒绝；Metadata保留独立上限。只读Engine观测入口改用此策略。未观测句柄和
既有`observe_operation`保留兼容行为；不增加TLS隐式状态或按workload的无界表。

## 3. 证明边界与验收

该策略只覆盖经过`DeviceIoGovernor`的I/O：`completed_read_bytes`是方向已分类的
governed读取量，不包括身份resolver、直接文件调用及逻辑驻留读取；不得直接写成
repair语义receipt的完整`backend_read_bytes`。任何绕过governor的I/O仍需审计与
系统调用级零写入门禁。

测试覆盖读/写/无方向分类，三项总量不变量，只读句柄对写和无方向数据的前置拒绝、
metadata准入、克隆与封闭、真实只读Engine打开和verify、持久目录树不变，及
通用stream writer可写路径回归。性能只针对新增方向判别做本机持久卷的CPU准入
对照，不以CPU-only结果宣称HDD性能认证。

## 4. 当前证据

本机单元测试证明普通观测账本把read/write/unclassified完成字节分别计入，
只读句柄在设备准入前拒绝写与无方向请求，标准governed writer的写和flush均未
触碰底层缓冲；普通观测writer封闭收据后也拒绝flush。
真实只读Engine打开和`verify()`的已完成governed数据字节全部归类为read，
Storage与artifact的定位读取明确构造read请求。完整Engine lib和工作区回归通过；
本机持久卷完整E2E重跑通过常规写入、备份、重启和只读副本服务。

本机持久卷30对交替顺序、每臂20,000次CPU-only准入对照：普通观测read句柄p50
9.50 ms/组，只读观测read句柄9.53 ms/组；配对相对变化均值+1.1%，bootstrap
95%区间-0.4%～+2.9%，不能据此断言有稳定速度差。更新后的未观测read与普通观测read
对照分别为6.49和9.47 ms/组，均值开销+46.0%（95%区间+44.9%～+47.7%）。
原始报告位于本机持久卷`target-test-data/`；这不是HDD吞吐/时延认证。

Metadata准入仍不细分只读与变更系统调用；resolver及其他未治理的直接系统调用、
Engine/Storage逻辑读取和终态repair语义receipt仍是开放门禁。
