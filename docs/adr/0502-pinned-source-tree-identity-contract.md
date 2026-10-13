# ADR-0502：固定源码tree身份合同

- 日期：2026-10-13；状态：已实现，本地及远程持久盘定向验证通过，第九个远程L3待执行
- 承接：ADR-0501、第八个全新远程软件L3失败
- 范围：历史writer与其他冻结源码输入的身份验证；不改变WAL格式、兼容语义或数据库产品代码

## 问题与实证

第八个全新远程根绑定源码revision `22408470`、tree `264c4ade`及产品revision
`0a3276ed`、tree `10ed28cd`。它从setup开始完成稳定准入，并依次通过：

- preflight、loopback、fmt、architecture、formal-docs和gate-tools；
- 严格Clippy 218秒、workspace build 611秒、workspace tests 752秒；
- ARM64交叉221秒、production build 8,006秒及production制品校验；
- client SDK 199秒、C ABI 602秒、MCP 242秒、SDK E2E 483秒；
- Retention控制714秒及publication fault矩阵1,002秒。

随后`legacy-writer`在1秒内退出1，stderr为
`legacy writer gate requires the exact clean pinned source`，后续阶段按fail-fast未执行。
stages日志SHA-256为
`83d8ce9d228f969a068241f7ac127e92430d1f0fccc1c1fe63b1a3bec608f5b9`，封存清单为
`f12b362edd8e275fe1038e3483d68d9b5e746dc73184274c26b885dbaf20df0c`。

诊断证明冻结legacy checkout的HEAD为可复现打包产生的snapshot commit
`b31728dc60ca74b703e9af20e5e4ecc0ea73cc58`，其tree精确为固定旧源码tree
`137fae0a2f759be5ce398e94abfe27ce3e68b901`，worktree状态输出为零字节；bundle
SHA-256为`4fe066bccea67f2959b55a8cb56b5688dac13eb3aa66a380a32a08bc3f1d4580`。
原始来源revision `3bc7c7e4275966c463da8f0452c25e3284d5ea40`不在最小snapshot bundle中。

runner的source guard按tree正确接受；`test-wal-legacy-writer.sh`却按原始commit ID拒绝。
因此失败是内容身份与提交身份合同不一致，不是旧源码、Cargo.lock或WAL兼容行为漂移。

## 决策

1. 冻结源码的可执行身份是Git tree及完全无附加成员的clean worktree。commit ID只作为
   来源元数据；可复现snapshot允许使用不同commit envelope，但tree必须逐bit相同。
2. 新增共通`scripts/verify-pinned-source.sh SOURCE EXPECTED_TREE`，验证绝对可解析的Git
   worktree、40位小写tree摘要、`HEAD^{tree}`精确相等、无tracked/index/untracked/ignored
   变化，并拒绝gitlink。失败关闭，且不修改、清理或checkout调用者目录。
3. legacy writer继续在脚本中固定原始revision和对应tree：helper验证tree，成功消息同时
   记录两者。不得把期望tree变成runner传入的可变参数，也不得仅依赖bundle文件名。
4. gate-tools加入持久仓库fixture：原commit与相同tree的空提交alias均须通过；错误tree、
   tracked、staged、untracked、ignored成员、gitlink/非仓库和非法摘要均须拒绝。fixture
   位于仓库`target/gate-tools`，不使用`/tmp`。
5. 第八根保持失败终态，不原地续跑。实现先做本地身份合同和完整gate-tools，再把同一
   文件传入独立远程定向根，验证snapshot alias及真实legacy writer；只有定向通过后才
   制作第九个全新L3根。

## 验收边界

tree验证证明被构建的tracked源码/Cargo.lock字节与固定来源一致；clean-all验证阻止
ignored build输入污染。它不把commit作者、时间、签名或历史图当作编译输入证明，来源
链由制品清单、固定revision元数据和bundle SHA共同记录。

完整第九轮L3通过前`software_l3_pass=false`、`execution_ready=false`。本决策不关闭
原生ARM64、物理HDD、双向互换、性能/P99/RSS、安全、断电或长稳门禁。

## 实现与验证终态

`955d5b3d`先冻结本决策，`263a6e10`实现共通只读tree/clean/gitlink验证器、legacy
writer接线和持久fixture正反自测。本地身份自测、完整gate-tools、architecture及
formal-docs均通过。远程持久ext4定向根中，snapshot alias真实验证、身份自测和完整
gate-tools均退出0；使用production等价`bash`调用的真实legacy writer在377秒退出0，
兼容测试1通过/0失败，结束后固定旧源码状态仍为零字节。

定向验证详见[验证记录](../PINNED_SOURCE_TREE_IDENTITY_VERIFICATION.md)及
[结构化摘要](../evidence/pinned-source-tree-identity-0502.json)。第八根失败终态保持；
第九根必须从包含实现与记录的冻结源码重新制作并从setup执行完整顺序链。
