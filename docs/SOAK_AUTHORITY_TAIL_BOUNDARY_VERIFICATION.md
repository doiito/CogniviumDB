# Soak authority尾部边界验证

- 日期：2026-10-12
- 设计提交：`12e6450dcf78b1c3e24638e898e8439a24c78fda`
- 实现提交：`c5b6c0fbf747e8b4be53b239ee337924d1cec88e`
- 实现tree：`fec563db97378310b3876b5f4e875758bbd2be76`
- 状态：远程持久盘定向与组件L2通过；第七、八个L3均越过本缺陷，第九个待执行

## 第五个远程L3终态

候选`b39787a2`/tree `49601c34`在全新持久ext4根完成162秒稳定准入、preflight、
loopback、fmt、architecture、formal-docs、gate-tools、217秒严格Clippy及622秒
workspace全量构建。workspace测试前再次等待122秒取得12个连续稳定样本；测试189秒
后在`cognivium-soak-certification`以75通过、2失败、2忽略退出101。后续阶段按
fail-fast未执行，不能与任何其他运行拼接。

失败用例模拟final已发布而同inode pending尚未删除的合法崩溃窗口。冻结程序在独立
持久ext4诊断根稳定复现：`linkat`成功；目录stamp在同一文件系统时间量子内未变化；
快路读取已提交anchor后只探测下一sequence的四个路径，没有探测实际存在的上一
sequence pending。相关线程跟踪SHA-256为
`5cec48a06551c8ca5be2a4d5b0e02aa198beb537b4bf0d40048237063b1f0e95`，父线程跟踪为
`f169283b9d62d76f3a6c5c9faf65b1b736ff9fb042358c0b2374c23074622904`。诊断TMPDIR和
测试数据均在该持久ext4根，不采用tmpfs。

## 修复合同

`DirectoryStamp`保留为廉价变化提示。复用已认证进度前还必须精确探测：

- 下一event的final与pending；
- 上一已提交event的pending（若有）；
- 下一diagnostic的final与pending；
- 最后已提交diagnostic的pending（若有）。

探测最多六个规范路径，空间和I/O次数均为O(1)，不枚举历史、不读payload、不等待时钟。
任何普通文件、symlink或特殊成员存在都禁用快路；I/O错误失败关闭；只有`NotFound`
表示为空。探针不执行删除，既有有界inventory、内容验证和幂等reconcile仍是唯一裁决者。

## 验证结果

| 范围 | 结果 |
| --- | --- |
| 远程新增精确合同 | 1通过/0失败 |
| 远程两项原失败合同 | 各1通过/0失败，无sleep或断言变更 |
| 远程Soak组件 | 78通过/0失败/2显式非功能忽略；doc-test 0失败 |
| 远程组件严格静态 | 全target、全feature、`-D warnings`通过 |
| 格式与规模 | `cargo fmt --check`通过；`authority_replay.rs` 315行 |

远程受测源码文件SHA-256为
`81f4da208d0f1c31e410a82d62ae6cef4af07e3446bdba9f63de1b07f906d4a5`；组件测试日志为
`53a6868ba19ad12f3bff5e40bc5c6d63421eb7fbff74ea9a0583379c4084c0d1`；严格Clippy日志为
`f2066ca264b9a8598ecd436c70919e1efe1acea4098ad2a13b5d82d67bc049ec`。

## 未关闭边界

定向与组件成绩不等于完整软件L3。第六个根在production构建期间因前台SSH断开触发
HUP trap，只记基础设施中断；第七个独立session根通过workspace测试、ARM64交叉和
production构建，证明本修复已越过原L3失败点，但随后在无关的Java源码编码门禁
fail-fast。第八个全新根再次通过workspace测试，并继续通过ARM64、production、SDK、
ABI、MCP、SDK E2E、Retention与publication fault阶段，随后在无关的legacy源码身份
门禁失败。必须在第九个全新远程根从setup、制品校验和稳定准入开始执行完整顺序链。
通过前
`software_l3_pass=false`、`execution_ready=false`。远程虚拟盘不替代独占物理HDD，
交叉编译不替代原生ARM64；双向互换、性能/P99/RSS、安全、断电和长稳门禁保持开放。
