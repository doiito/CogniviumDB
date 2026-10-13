# 文件系统身份与内容证明复用验证

- 日期：2026-10-12
- 设计提交：`041d50e04c0d5c260421263016c9d7ae7b5db48f`
- 实现提交：`60b87ae4231da0ba1411b3b946806f70f8dc4e16`
- 实现tree：`3855e24553158f0bfad59848d896bc11390250cf`
- 状态：合同修正与L1/L2通过；第五个远程L3相关测试通过、后续Soak测试失败

## 第四个远程L3终态

ADR-0496候选在全新持久ext4根完成setup、稳定准入、preflight、loopback、fmt、
architecture、formal-docs、gate-tools、严格Clippy和workspace全量构建。严格Clippy
219秒退出0，workspace build 607秒退出0。workspace测试173秒后以176通过、1失败、
0忽略退出101；后续阶段按fail-fast未执行，不能拼接成L3通过。

唯一失败是旧测试`member_identity_detects_same_length_changes_in_constant_space`。
冻结程序单独复现仍失败。系统调用跟踪确认7字节创建写、1字节原地覆盖和`fsync`
均成功，而覆盖前后两次`statx`的device、inode、长度、mtime和ctime逐字段相同。
目标ext4主机`CLK_TCK=100`；纳秒字段表示不保证每次写入获得不同时间值。

workspace阶段I/O full avg10最高7.52%，但同一冻结程序在随后空闲主机仍确定失败，
且跟踪直接给出相同元数据，因此根因不是把压力失败误记为产品缺陷。原L3根、
stdout、阶段日志和`strace`均封存，不续跑。

## 合同修正

`FileIdentity`现在明确为attempt-local、常量空间的proof-reuse guard，而非内容摘要：

- 保证拒绝device/inode替换、长度变化及mtime/ctime可见变化；
- payload真实性继续由本次BLAKE3完整证明或Merkle叶覆盖证明提供；
- 同一文件系统时间量子内保留全部可观察元数据的原地写不在O(1)身份保证内；
- 安全前提是repair全过程持有独占root lock且workspace为该owner私有namespace；
- 允许绕过锁的同权限外部writer时，必须重新做内容证明或采用经独立认证的强制
  不可变后端，不能把metadata guard宣传为对抗该威胁的能力。

Merkle树没有被误用为零读取变化探测器。没有可信脏页通知时，为证明任意叶均未
变化仍须覆盖读取payload；增加sleep只掩盖时间量子问题，未进入实现。

## 验证结果

| 范围 | 结果 |
| --- | --- |
| 本地精确合同 | 2通过/0失败；同长度inode替换、显式metadata-visible同长度原地写 |
| 本地受影响组件 | `replication-local` 178通过/0失败/0忽略，305.27秒 |
| 本地严格静态 | 全目标/全feature Clippy、fmt、architecture、formal-docs均通过 |
| 远程精确合同 | 相同tree `3855e245...`，2通过/0失败/176过滤，Rust 1.98.1、GCC 14.2.0 |
| 文件规模 | `file_identity.rs` 169行、`repair_coverage.rs` 429行，均低于3,000行 |

远程精确日志SHA-256为
`45231fb7ad02a026a6274c485b311626675cd56516384d0c742f0bf4e0b4bd10`，实际测试程序
SHA-256为`1415d48e96208751a9e4b179887916a66e1fef331463d8fe37784e0d395f7cb4`。
该远程定向成绩验证修复，不等于完整L3。

## 后续L3边界

第五个全新远程根的完整workspace运行没有复现本ADR失败，但在独立Soak authority
尾部测试以2项失败停止，见[ADR-0498验证](SOAK_AUTHORITY_TAIL_BOUNDARY_VERIFICATION.md)。
第七、八根workspace也通过本合同；第八根继续通过后续SDK、Retention和publication
fault阶段，随后在无关的legacy源码身份门禁失败。第九个候选必须以新revision/tree
生成确定性snapshot、artifact manifest及runner绑定，
从制品校验和稳定准入开始执行完整顺序链。通过前
`software_l3_pass=false`、`execution_ready=false`。远程虚拟磁盘不替代物理HDD，
交叉编译不替代原生ARM64；双向互换、性能/P99/RSS、安全、断电和长稳门禁保持开放。
