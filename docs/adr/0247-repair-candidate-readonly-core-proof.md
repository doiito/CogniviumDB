# ADR-0247：repair候选的只读Engine核心证明

- 状态：Partial implementation；只读核心证明和真实seed测试已完成，最终repair语义收据未完成
- 日期：2026-09-22
- 关联：ADR-0237、0238、0241、0243、0246

## 1. 目标与边界

当前repair发布内核只有可替换的语义验证端口，尚无Engine实现。本阶段先抽出可独立
认证的只读核心证明：在一个固定候选root下，验证`RECEIVER.json`与来源Manifest
完全一致，打开只读Engine，执行真实`verify()`，核对installed head，并将provider
权威物理清单与Manifest的`database/`成员双向绑定。它不签发最终语义receipt，也不
冒充代表性查询、完整metadata/直接I/O或全链路deadline证明。

## 2. 模块边界与执行顺序

`replication-local`新增无状态receiver校验入口，使用已存在的严格只读bounded读取
与控制envelope验证，返回实际文件长度和摘要；调用者将其与Manifest中的唯一
`RECEIVER.json`成员比较。不得为了取得摘要先构造长寿命control再重复读一次。

Engine的`replication/repair_candidate.rs`使用显式request对象承载只读配置、
候选root、有效来源Manifest、父预付费内存、设备操作限额和deadline，以便后续适配器
复用而不扩张位置参数。流程固定为：验证候选真实目录和
Manifest；从候选root所在设备建立read-only operation observer与runtime绑定；
用同一观测句柄验证候选数据namespace和receiver；从同一内存能力构造Engine资源根，打开`database/`；
`verify()`并核对commit head；复用物理备份计划冻结权威文件集合并双向比较；关闭
Engine和观测句柄后seal终态设备账本。任一步失败即不返回成功证明；不得更改候选。

证明对象记录实际receiver完整性、Engine verification report和封闭的设备收据。
其中设备收据仅代表经过governor的操作，不上升为最终repair收据。不得把它的
`completed_read_bytes`直接抄入`backend_read_bytes`，因为resolver、metadata直接
系统调用和其他下游直接读取尚未完成归属。现有namespace枚举仍有未逐项计费的
metadata系统调用及与成员数相关的堆分配，后续须改为固定空间/内存计费实现。
namespace枚举复用generation清单校验，但候选模式只允许额外出现合法类型的
`repair-control/`与`GENERATION.json.next`；这两个发布控制成员的内容由外层repair
workspace状态机核验，本核心证明不为它们签名。其他根成员、`database/`和Merkle
sidecar的路径、类型与长度仍须与Manifest精确相等。
候选在调用期间的完整namespace身份前后对拍也由外层workspace负责；独立调用本
局部API时，调用者必须另行排除并发修改，不能把返回对象用于发布授权。

## 3. 失败关闭与测试

配置必须显式为`ReadOnlyReplica`，候选root和`database/`均为真实目录；receiver
状态、长度或摘要、Engine head、database清单任一不匹配均拒绝。读操作额度不足
须在I/O前拒绝。本机持久卷测试使用真实backup→seed生成候选，已覆盖正常证明、
receiver同长度篡改、数据库多余/缺失成员、错误head、低预算、独立内存根，以及
候选合法发布控制成员；正常与失败路径均比较候选目录树字节。源码规模维持每文件
不超过3,000行。

ADR-0248已追加固定head的Resource/Claim代表性查询oracle，但它只覆盖固定策略，
不将局部proof扩张为完整语义收据。最终生产门禁仍须实现完整请求级资源收据、repair发布/恢复
真实适配器及系统调用级零写入故障矩阵，并在物理HDD及x86-64/ARM64原生环境认证。
