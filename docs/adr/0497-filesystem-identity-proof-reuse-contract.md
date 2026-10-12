# ADR-0497：文件系统身份与内容证明复用边界

- 日期：2026-10-12；状态：已实现且L1/L2通过；第五个远程L3在后续Soak测试失败
- 承接：ADR-0237、ADR-0496第四个远程L3候选
- 范围：generation repair同一尝试的内容证明复用；不改变持久格式、Manifest、API或索引格式

## 问题与实证

第四个全新远程L3根完成preflight、loopback、格式、架构、正式文档、工具合同、严格Clippy和
workspace全量构建后，在workspace测试中以176通过、1失败退出。唯一失败是
`member_identity_detects_same_length_changes_in_constant_space`：测试创建7字节文件后立即原地覆盖首字节，
并假定`fsync`后由长度、设备、inode、mtime及ctime组成的`FileIdentity`一定变化。

冻结测试程序的单次精确复现和`strace`证明：`write("payload", 7)`、`write("P", 1)`与`fsync`
均成功，但两次`statx`返回完全相同的inode、长度、mtime和ctime。目标是ext4，内核`CLK_TCK=100`；
文件系统字段具有纳秒表示不等于内核每次写入都产生不同纳秒时间值。同一coarse-clock量子内的等长原地写
可以具有相同的全部现有身份字段，因此失败稳定可复现，不是I/O压力、缓存、漏跑或偶发远程环境问题。

## 不可能边界

只观察文件长度、路径和有限元数据，无法严格判定任意内容是否变化。Merkle树也不改变这个边界：已保存的
Merkle root证明期望内容，检测当前payload任意位置的未授权变化仍须读取对应叶；在没有可信脏页通知时，
证明“任意叶均未变化”最终仍是全覆盖读取。sleep只会让特定测试跨过时间量子，不能建立生产正确性；增加
btime、block数、mode或inode generation也不能保证原地内容写一定改变这些字段。

## 冻结合同

1. `FileIdentity`是同一次repair尝试中的O(1) proof-reuse guard，不是内容摘要。它保证检测路径指向不同
   device/inode、长度变化以及mtime/ctime可见变化；不声称检测保留全部可观测元数据的原地写或静默介质翻转。
2. payload真实性只来自本次BLAKE3完整证明或Merkle叶覆盖证明；跨进程恢复必须重建内容证明，不能持久化
   `FileIdentity`冒充内容健康。
3. proof reuse的安全前提是`LocalGenerationStore`持有同一稳定inode上的独占root lock，repair workspace
   是该owner的私有namespace，产品内其他writer必须遵守同一锁与不可变generation协议。身份检查是对
   程序缺陷、路径替换和普通并发漂移的附加失败关闭，不是对绕过锁的同权限恶意writer的安全边界。
4. 若部署的威胁模型允许其他进程绕过root lock写payload，必须选择重新执行最终内容证明，或未来经独立
   能力探测与故障认证的fs-verity/等价强制不可变后端；不得把当前metadata guard宣传为该能力。
5. 测试必须验证合同而不是调度偶然性：同长度替换必须通过不同inode稳定拒绝；原地写用显式不同mtime
   验证“metadata-visible change”分支。不得依赖sleep、CPU速度、文件系统时间戳量子或反复运行挑绿色。

## 实现计划

1. 将原单一测试拆成“同长度inode替换”和“同长度、显式metadata-visible原地写”两个确定性合同测试；
2. 在`FileIdentity`及ADR-0237补充proof-reuse边界，移除“任何同长度写都必然检测”的过度表述；
3. 保留现有常量空间滚动摘要、持久格式和运行时热路径，不增加每文件sleep或第二次全量Hash；
4. 使用Rust 1.98.1和GCC 14.2.0先运行精确测试与`replication-local`受影响回归，再制作新候选；
5. 第五个全新远程根从artifact校验与稳定准入开始完整执行L3。旧失败根只保留证据，不续跑。

## 验收与非声明

- 两个新合同测试在本地持久ext4及远程持久ext4均确定通过；原冻结程序在远程仍确定失败，作为根因对照；
- `replication-local`全目标/全feature严格Clippy与测试通过，架构和正式文档门禁通过；
- 新源码revision/tree的远程L3完整顺序链退出0后才能记录`software_l3_pass=true`；
- 本决策不把远程虚拟磁盘记为独占物理HDD，不替代原生ARM64、性能/P99/RSS、断电或长稳门禁；
- 本决策不新增“防恶意同权限进程篡改”声明，也不把Merkle sidecar误述为无需读取payload的变化探测器。

## 实现终态

`60b87ae4`已把旧调度相关测试拆为同长度inode替换和显式metadata-visible同长度写两个
确定性合同，并在`FileIdentity`源码及ADR-0237固定能力边界。本地精确2项、组件178项、
严格Clippy及静态门禁通过；相同tree在远程持久ext4精确2项通过。第四个失败根和冻结
程序复现保留，不以新成绩改写。完整记录见
[文件系统身份验证](../FILESYSTEM_IDENTITY_PROOF_REUSE_VERIFICATION.md)及
[结构化摘要](../evidence/filesystem-identity-proof-reuse-0497.json)。

第五个全新远程根中的相关repair测试已通过；完整workspace随后因独立的Soak authority
尾部快路缺陷退出101，见[ADR-0498](0498-soak-authority-tail-boundary-validation.md)。
因此本ADR的相关回归已进入实际整仓执行，但不能把失败批次记作完整L3通过。
