# 封存可执行制品规范模式验证

- 日期：2026-10-14
- 设计：`d4efe229`、澄清`761bef9c`
- 实现：`2beb554d` / tree `7bf3281c7c9cba75f9b55bfbce2ae9c322faba74`
- 状态：本地专项与第十二个全新远程软件L3通过

## 第十一根结果与逃逸缺口

第十一个全新远程根`/home/tukj/cogniviumdb-l3-a2506eb9-01`从setup开始完成当前
软件L3，runner于2026-10-13 16:14:03 UTC以退出0终止。它通过稳定准入、preflight、
loopback、静态门禁、严格Clippy、workspace build/tests、ARM64交叉、production、
SDK/C ABI/MCP合同、SDK E2E、Retention控制、publication faults、legacy writer、
八种daemon E2E、MCP E2E和final verify。完整`stages.log` SHA-256为
`dfaaedd84662500a5b49d52fde3e4a0e4b1eac1acae4b955c9f9503465834dcf`。

最终清单、消费闭合报告和摘要表的SHA-256分别为
`9ba375ce22439934c3bfea50278a58044c4e0c6a8b4d815f9745721fc03d80db`、
`0dc69f871e1d26a24b72844b1c3d4fbcb1a399337fdeb5c831c467d957d14e0a`和
`e36475d37f4a0c727c558ca5485c7f2504151c99cf2f2a71ceadd9d46542980c`；14份消费收据
均绑定封存绝对路径和摘要。两项产品内容摘要为：

| 成员 | 字节 | SHA-256 |
| --- | ---: | --- |
| `cogniviumd` | 26,355,336 | `2b5cfe38e5ac18d01d18986217a87f20ca025d906874db2bdf047540282c9dae` |
| `cognivium-mcp` | 8,826,216 | `a1c4cb4dc12a63b1b5b181d6220e668d7db258848647226444263ac4c062a1c2` |

但runner结束后的独立inode审计得到根/成员/manifest为`0555/0500/0444`，清单也记录
成员`0500`。当前验证器允许任意四位八进制模式，只核对inode与清单一致，因此该结果
在旧合同下为真通过，却违反ADR-0504文档声明的固定`0555`发布语义。不能把第十一根
作为规范模式通过证据；`software_l3_pass`对当前候选仍为false。

## 修复

封存低层模块现在以唯一`SEALED_EXECUTABLE_MODE = 0o555`驱动目标fd的`fchmod`、
manifest记录和验证器。来源只需是无链接普通文件、有执行位且调用者实际可读；来源
的owner/group/other位不再传播。验证器分别要求manifest字段和inode精确为`0555`，
所以把两者同时改成`0500`也不能形成自洽逃逸。来源打开失败被转换为合同错误，保持
失败不发布边界。

产品流夹具以真实远程同类的`0500`来源开始，封存后显式断言根、daemon、MCP和
manifest分别为`0555/0555/0555/0444`，再执行resolver、来源篡改隔离、真实执行与
14类消费收据闭合。

## 本地验证

本轮按变更风险执行专项和工具层回归，没有在已清理target后重新构建全工作区：

| 范围 | 结果 |
| --- | --- |
| Python封存合同，默认外层环境 | 13通过/0失败 |
| Python封存合同，外层`umask 077` | 13通过/0失败 |
| 来源模式×封存umask | `0755/0700/0555/0500` × `022/077/777`共12组合；每组均完成seal、verify和verify-consumption |
| 负例 | 无执行位来源无部分发布；manifest与inode同时为`0500`仍拒绝 |
| `0500`来源产品流 | 默认和外层`umask 077`均退出0 |
| 完整`test-gate-tools` | 默认和外层`umask 077`均退出0；内含13项新合同和产品流 |
| architecture、formal-docs、Python编译、diff check | 全部退出0 |

实现文件SHA-256为：

| 文件 | SHA-256 |
| --- | --- |
| `scripts/lib/sealed_artifacts.py` | `961da4925ea83fa2f39ff274ed978f7941124f1b6bae96a5815d62217a8c0f9f` |
| `scripts/tests/test_sealed_artifacts.py` | `dd37e13f75ab69ed41757361a1480de54e9a7e4df2818ed9dc2e49caa5e64181` |
| `scripts/tests/test_sealed_product_flow.sh` | `26924ccef7d1da3c09f010d0637f5387f04f04a0706347583205d4f458852c84` |

## 第十二根完整软件L3

第十二个全新远程ext4根`/home/tukj/cogniviumdb-l3-74dfb378-01`绑定候选
`74dfb378a94c4437c8b3fabc5c4d2107c708fe99` / tree
`b94ed60d9eeacecd152c74be1d99e31e096c8fb2`，其中产品实现绑定
`2beb554da218d0d05268d452a09fb3d7c24f32bb` / tree
`7bf3281c7c9cba75f9b55bfbce2ae9c322faba74`。runner从2026-10-13
16:30:44 UTC开始，于20:12:20 UTC以退出0终止；没有续跑或拼接前根。

完整链通过稳定准入、preflight、loopback、格式/架构/正式文档/gate-tools、严格
Clippy、workspace build/tests、规定ARM64交叉、production build、五SDK、C ABI、
MCP合同、SDK E2E、Retention控制、publication faults、legacy writer、八种daemon
E2E、MCP E2E和final verify。production build实际用时8,215秒，完整阶段日志
SHA-256为`51769f2417c652fa099a52551a6aa03d6ed22cdb85bf3ab7fd09b3f184a9f211`。

final verify后的独立审计结果为：

| 成员 | 模式 | 字节 | SHA-256 |
| --- | --- | ---: | --- |
| 封存根 | `0555` | - | - |
| `cogniviumd` | `0555` | 26,355,336 | `c3e2d24813c936ba68d9319aa3606ac7b94b3ac65c4216dc88b7e4bfd2ac06f4` |
| `cognivium-mcp` | `0555` | 8,826,216 | `e9c84ade87e96f513231873c3499f0656e9bf24ab391f19b9b7dede2988fccf8` |
| `manifest.json` | `0444` | 542 | `f37127d8d80823b098956a75abe756ecb6d480b8e6dbc722c4f3dcf308d38116` |

最终清单、消费闭合报告、摘要表及证据目录绑定表SHA-256分别为
`b74ac41349372569a54cdee5863c2fe6960382c5716963bf9c08a9bacdb2e112`、
`4bde77add19d1cf2b3e3d0e10dc024f26713a65d948c29cbe6d391b0379919f2`、
`cb157a013796fc0d9d5f9c4e9fc533e51b4578ff012c2381e6b042850c59d059`和
`67c16bc462d5b5f29fa62c8976b3b0b2fc1f3affe03d1e8787a5b5f133d55379`。
14份消费收据全部绑定上述封存绝对路径和二进制摘要。因此第十一根暴露的来源模式
传播缺口已由新实现和一条从setup开始的完整L3同时关闭，`software_l3_pass=true`。

## 开放门禁

第十一根保持原始退出0和错误模式证据，不原地修改或拼接；第十二根是独立完整执行。
软件L3通过只关闭规范封存模式与当前软件组合门禁，不代表原生ARM64执行。双向格式
互换、物理HDD、规模/质量、RSS/P99、安全、断电恢复和长稳等非功能门禁继续开放，
所以全产品`execution_ready=false`。
