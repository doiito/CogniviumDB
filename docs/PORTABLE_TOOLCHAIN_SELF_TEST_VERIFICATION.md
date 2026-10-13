# 可移植工具链根自测合同验证

- 日期：2026-10-12
- 设计提交：`c9f738f696b468eb4491d937249f5a40fa54ba89`
- 实现提交：`e412948d58f42a4d082c12f83d6798396c3ce285`
- 实现tree：`3b3f5ad29484d0acee3fa68305b92c82b3fb43f5`
- 状态：L1/L2及远程gate-tools阶段通过；完整软件L3仍未通过

## 触发失败

ADR-0494第一个远程根在setup中因源码bundle具有`main`但无自动remote HEAD而
失败，未进入构建；runner显式`--branch main`后，本地两份真实clone的tree分别
精确匹配当前源码和legacy。第二个全新根完成setup及152秒稳定准入，preflight、
loopback、fmt、architecture、formal-docs通过，在gate-tools退出2。

64个先行子测试全部通过，唯一错误为专项自测清除显式工具链根后要求远端系统
默认路径。35秒运行期内I/O full最大avg10为4.03%、CPU some低于2%、memory
full低于0.54%，不是压力越线。两个失败根均fail-fast并封存，不续跑、不拼接。

## 实现与验证

专项测试现在冻结调用者传入根，并以effective root运行真实编译器用例：未设置
时仍要求原默认根，设置时验证该绝对根。生产函数中的默认表达式另由精确源码
断言固定；带空格显式根及相对、缺失g++、错误版本、错误/不一致target等负例
没有删除或放宽。

| 门禁 | 结果 |
| --- | --- |
| 未设置override的专项 | 通过，解析真实默认GCC/G++ 14.2.0 |
| 显式真实根专项 | 通过，保留并验证显式根 |
| gate-tools | 通过，64个Python用例及shell/native合同 |
| fmt/architecture/formal-docs | 全部通过 |
| 变更边界 | 仅测试脚本14增/4删；Rust产品、格式、API、deadline及矩阵不变 |

## 远程复验与待执行边界

第三至第五个全新远程根的gate-tools均退出0，证明显式可移植根自测修复已进入真实
runner；第三根随后在宿主ABI失败，第四、第五根通过strict/build后分别在ADR-0497
和ADR-0498测试失败。第七、八根及ADR-0502定向根的完整gate-tools也均退出0；第八根
稍后在legacy源码身份门禁失败。阶段通过不能拼接为完整L3。新revision/tree必须在
第九个全新根从setup执行完整顺序链。完成前`software_l3_pass=false`、`execution_ready=false`；原生ARM64、物理HDD
及全部非功能认证不因本修复关闭。
