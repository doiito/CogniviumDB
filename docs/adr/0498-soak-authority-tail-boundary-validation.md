# ADR-0498：Soak authority尾部边界精确验证

- 日期：2026-10-12；状态：已实现且远程组件L2通过；第七、八个L3已越过本缺陷，第九个待执行
- 承接：ADR-0497、第五个远程软件L3失败
- 范围：Soak authority unchanged-state快路；不改变wire、计划格式、CLI或生产deadline

## 问题与实证

第五个全新远程根绑定`b39787a2`/tree `49601c34`，完成162秒稳定准入、preflight、
loopback、fmt、architecture、formal-docs、gate-tools、217秒严格Clippy及622秒
workspace全量构建。workspace测试前再次等待122秒取得12个连续稳定样本，随后测试
189秒以75通过、2失败、2忽略停止在`cognivium-soak-certification`：

- `startup_publishes_and_cleans_diagnostic_pending_tails`；
- `startup_removes_a_matching_post_publish_pending_tail`。

两个用例都先形成已经发布的final，再把同一inode硬链接成对应`.pending`，模拟
“link final已耐久、unlink pending尚未完成”的合法崩溃窗口。`SoakStore::open`返回
成功且authority计数正确，但没有删除pending。

冻结程序的系统调用跟踪证明：硬链接成功后，events目录的mtime/ctime仍等于authority
state中保存的`DirectoryStamp`。`resume_unchanged`因此进入快路；它验证了已提交anchor，
但只探测下一event/diagnostic边界，不探测刚提交尾部的pending名称，所以直接复用状态，
没有进入inventory和现有幂等reconcile。该问题与ADR-0497同属coarse filesystem clock
事实，但这里的测试没有过度承诺：post-publish pending是产品协议必须恢复的状态。

## 决策

`DirectoryStamp`继续作为廉价的namespace变化提示，不能单独成为unchanged-state证明。
在复用authority state前，固定执行以下常量数量的精确`symlink_metadata`探测：

1. 当前event sequence的final和pending，检测state之后的新发布或写前状态；
2. 当前event sequence减一的pending（若存在），检测刚发布final后的未清理尾部；
3. 当前event sequence/下一attempt的diagnostic final和pending；
4. `last_diagnostic_identity`对应的pending（若存在），检测刚发布diagnostic后的未清理尾部。

任何路径存在，不论是普通文件、symlink或特殊成员，都返回“快路不可用”，由既有有界
inventory、内容验证和reconcile裁决；不是在探针内直接删除。I/O错误继续失败关闭，只有
`NotFound`表示边界为空。clean快路最多增加两个metadata探测，不分配文件列表、不读取
payload，也不按历史事件数量增长。

## 为什么不删除快路或等待时间量子

- 每次启动全量枚举/重放会破坏authority accelerator对长稳记录的设计目标；
- sleep不能建立崩溃恢复正确性，且把文件系统时钟粒度变成启动延迟；
- 对产品自身可能留下的pending，canonical名称由已认证progress精确导出，O(1)前驱/后继
  探测足以覆盖write/link/unlink协议的两个合法尾部窗口；
- 任意绕过锁写入的历史未知文件仍由目录stamp变化、周期full rescan和完整inventory处理，
  不把本修复宣传为对恶意同权限writer的完整namespace认证。

## 实现与验收计划

1. 在`authority_replay.rs`抽取统一的“任一路径存在”失败关闭helper，并扩展尾部边界；
2. 保留两个原始高层崩溃恢复测试，不加sleep、不改断言；增加直接覆盖前驱event/diagnostic
   pending探测的精确单元合同，避免测试只依赖文件系统时间戳偶然性；
3. Rust 1.98.1/GCC 14.2.0运行精确失败2项、新helper合同、Soak组件及严格Clippy；
4. 相同tree在远程持久ext4运行精确测试；随后才制作第六个全新L3根；
5. 第五个失败根封存，不续跑，不把其通过前缀拼接给新候选。

完整L3通过前`software_l3_pass=false`、`execution_ready=false`。本决策不关闭原生ARM64、
物理HDD、性能/P99/RSS、安全、断电或长稳门禁。

## 实现终态

`c5b6c0fb`在`authority_replay.rs`实现最多六次的精确边界探测：原四个后继边界之外，
增加上一已提交event的pending和最后已提交diagnostic的pending。任意类型成员存在均
禁用快路，只有`NotFound`视为空；错误失败关闭，清理仍完全交由既有inventory/reconcile。

相同源码文件SHA-256在本地与远程均为
`81f4da208d0f1c31e410a82d62ae6cef4af07e3446bdba9f63de1b07f906d4a5`。远程持久
ext4上新增合同、两项原失败合同通过，Soak组件78通过/0失败/2显式非功能忽略，组件
全target/feature严格Clippy通过。第六个根在production构建期间因SSH/HUP基础设施中断；
第七个根的workspace测试、ARM64交叉和production构建均通过，随后因无关的Java源码
编码合同在client SDK fail-fast。完整记录见
[验证报告](../SOAK_AUTHORITY_TAIL_BOUNDARY_VERIFICATION.md)及
[结构化摘要](../evidence/soak-authority-tail-boundary-0498.json)。第五个L3失败事实不被
这些定向成绩改写。第八根再次通过workspace并继续越过SDK、Retention及publication
fault阶段，随后在无关的legacy源码身份门禁失败；第九个全新根通过前仍不声明软件
L3通过。
