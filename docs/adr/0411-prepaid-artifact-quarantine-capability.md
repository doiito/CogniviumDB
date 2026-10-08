# ADR-0411：发布前预付制品隔离能力，避免压力下再次申请清理内存

- 日期：2026-10-08
- 状态：1a0552e1先行设计后52c4b019实施；实际本地准备/原压力失败/模块消费者283项与strict/cross通过，完整L3/N待验
- 输入：0832a2f8消费者110通过/1失败/1忽略，11:06:40 UTC终态101

## 已证明的生产缺口

真实online_memory_rejection夹具在耐久发布后把实际load父池压到剩余1字节。
新共享保护先拒绝open，随后Engine尝试quarantine也需新guard预约，再拒绝，
实际rejections=2；后续隔离断言尚未执行。不能仅将计数1改2或允许未隔离制品。
所有原失败及程序/源码终态绑定保留，strict/cross尚未运行。

## 共通SPI及所有权

Index API增加独立ArtifactQuarantinePreparation trait：唯一key、保留费用和
消费型quarantine(reason)。ArtifactStore.prepare_quarantine(key)是可扩展、
对象安全的借用返回值；未支持的适配器明确unsupported，不伪造能力。准备
只校验key/路径并预约原load父池，不做文件系统I/O，未来目录可尚不存在。
它不是逻辑preWAL独占claim，不保证已持锁或可忽略其他reader。

Local独立quarantine_preparation模块拥有Store借用、规范key/path及预付
reservation。实际费用覆盖准备Box/结构/key/path、guard/Arc及转换重叠，先
收费后克隆/分配，不建独立父池。消费时将预约移入GenerationProtection；
预付额度不足仍拒绝。实际NOFOLLOW、治理metadata、锁忙、inode复核、无覆盖
rename及两个父sync全部沿用；未知/不存在目录、错误/unwind归还预约。

Engine的Published准备结果拥有该能力，外部构建、eager artifacts及learned
sparse都在真实publish之前获取，NonPersistent不收费。保持到reopen、ready
校验和Catalog提交完成。对应三个失败路径先释放自己已打开/缓存的index，
再消费预付能力；成功则释放。其他reader锁忙时不强制移动，记录physical
pending，仍返回原build错误，不提交Catalog/WAL。旧activation/恢复合同不改。

## 测试及边界

新增实际本地准备测试：准备零metadata/data、父池拒绝零I/O；用实际预约后
将同池剩余压到1字节，exclusive隔离成功且无第二次拒绝，所有费用归零；
另一真实reader存在时锁忙零rename，失败/unwind释放预约。非Writable拒绝。
Engine原1字节发布后注入器保留原时机及实际账户，记录注入前已经保留的清理
费用；触发点仍严格剩余1字节。请求返回后已释放该费用，故剩余=原保留+1，
不是放宽拒绝阈值。原rejections=1、零Catalog/WAL提交、真实隔离/同key恢复
及父池归零断言保留，并要求预留费用非零。

先L1新反例和原失败，之后仅补受影响模块/生产消费者及strict/固定cross。
此前110通过包含真实恢复故障矩阵，保持原身份不立即重跑未受影响矩阵；
稳定批次仍需组合L3。无需云服务器，不修改生产cap/deadline、格式、默认
并发、命名样本或双原生/HDD/N门禁。公共逻辑claim与有界债务仍开放。
