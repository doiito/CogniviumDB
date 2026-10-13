# 封存可执行制品规范模式验证

- 日期：2026-10-14
- 设计：`d4efe229`、澄清`761bef9c`
- 实现：`2beb554d` / tree `7bf3281c7c9cba75f9b55bfbce2ae9c322faba74`
- 状态：本地专项和工具门禁通过；第十二个全新远程软件L3待执行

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

## 开放门禁

第十一根保持原始退出0和证据，不原地修改或拼接；它暴露的规范模式缺口由本轮本地
专项关闭。下一步必须从包含实现和记录的新冻结tree建立第十二个全新远程根，完整重跑
软件L3，并在final verify直接断言真实production成员为`0555`。在此之前
`software_l3_pass=false`、`execution_ready=false`。原生ARM64执行、双向格式互换、
物理HDD、规模/质量、RSS/P99、安全、断电恢复和长稳等非功能门禁继续开放。
