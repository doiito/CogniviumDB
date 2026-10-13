# 封存制品umask独立性验证

- 日期：2026-10-13
- 设计：`dbc2fe63` / tree `71d24e30b881996b5405f167db6b54b933b98dc8`
- 实现：`27acbeb5` / tree `8ce13df3dc7af087e87649bc18193fbd1fd640a9`
- 状态：目标创建umask缺口已修复；后续来源模式传播缺口由ADR-0505承接

## 第十根终态

第十个远程根使用新的runtime/evidence和精确source tree
`768a8c704bb7d4f431e6615e639149c0c0e6cb23`。输入归档、自身runner哈希和约1.27 TB
容量预检通过；稳定准入在152秒取得12个连续合法样本。setup、preflight、双向loopback、
fmt、architecture及formal-docs均退出0。

`gate-tools`于37秒退出1，封存合同10项中7项在fixture封存后的立即验证失败；后续
Clippy、workspace、ARM64交叉、production和全部运行时阶段均未执行。整根终态为失败，
不得原地续跑或继承任何通过前缀：

| 证据 | SHA-256 |
| --- | --- |
| `stages.log` | `0a858da159c5dbbe3410325b2e512e059f3330330023b8fe11da6fb430be82ae` |
| `gate-tools.stdout` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `gate-tools.stderr` | `0da5273460fd7439dd6085125813dc0b009666cbe4a9898e640b28de310120e2` |

## 根因与反例

`os.open(..., mode=0555)`的mode参数不是最终权限，内核会应用调用进程的umask。
runner的`umask 077`把成员创建为`0500`，清单按来源可执行位记录`0555`；立即校验因此
以模式不一致拒绝。相同源码在本地外层`umask 077`下稳定得到10项中的7项错误，证明
远端结果可复现且不依赖远端I/O或调度。

通过修改全局umask绕过并不安全：umask属于进程共享状态，可能影响并发调用方创建的
其他文件。实现改为在已通过`O_EXCL|O_NOFOLLOW`打开的fd上落实精确模式，保持原子性、
路径替换防护及错误即不发布语义。

## 修复验证

| 范围 | 结果 |
| --- | --- |
| 封存合同默认环境 | 11通过/0失败 |
| 封存合同外层`umask 077` | 11通过/0失败 |
| 子进程mode矩阵 | `022/077/777`全部通过；根/成员/manifest精确为`0555/0555/0444` |
| 封存产品流和显式resolver（`umask 077`） | 均退出0 |
| Retention控制静态合同 | 26通过/0失败 |
| 完整gate-tools（`umask 077`） | 退出0 |
| architecture、formal-docs、Python编译及diff check | 全部退出0 |
| 真实production daemon/MCP封存（`umask 077`） | 封存、模式检查和重新验证全部退出0 |

真实制品仍为26,344,392/8,797,768字节，SHA-256分别为
`0f91a17a91c21ba11390d1ade8faeaad80b38eb3b985b8ca4ae227f87238430c`和
`6f7724e15acbf29fc59573f88c455851e1a704c98f3b72329f8622ee76cff032`；清单SHA-256
仍为`a7c70acfaed91290eab13941d3fc8c97ebc33d6f252161ad99dfd1109ce1f5ba`。这说明修复只
消除环境权限漂移，没有改变发布内容或清单语义。

## 开放门禁

本记录不把第十根改写为通过。下一步只能从包含实现与记录的新冻结tree创建第十一个
全新远程根并从setup运行完整链。原生ARM64执行、双向格式互换、物理HDD、规模/质量、
RSS/P99、干扰、断电、安全和长稳仍独立开放；`software_l3_pass=false`、
`execution_ready=false`。

## 后续审计

第十一个全新远程根在旧门禁下完整退出0；结束后的独立inode审计发现其来源和封存
成员均为`0500`，而验证器只检查清单与inode相等。本记录的本地真实制品来源为`0755`，
故“真实成员为`0555`”不能外推为来源模式独立。该历史结果不删除也不改写；后续以
[ADR-0505](adr/0505-canonical-sealed-executable-mode.md)和
[规范模式验证](SEALED_CANONICAL_MODE_VERIFICATION.md)为准。
