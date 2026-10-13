# 封存生产制品与精确消费合同验证

- 日期：2026-10-13
- 设计：`b7aa3eac` / tree `e476e7754e4de801089f16eb71f633a54eab83ae`
- 实现：`eddfb335` / tree `f94838491309c46108ab09a63baeaec060dba383`
- 状态：本地真实制品专项通过；全新远程软件L3待执行

## 缺陷终态

第九个全新远程根从setup执行到最终校验。strict、workspace build/tests、ARM64交叉、
production、五SDK、C ABI、MCP合同、五SDK E2E、Retention控制、publication faults、
legacy writer、八种daemon配置和MCP E2E全部通过；最终校验仍以退出1正确终止整根。

失败原因不是业务断言，而是production阶段记录了Cargo target中的可变输出路径。
后续合法的不同package/feature构建重新链接了同名路径：daemon摘要从
`3bdb75d095d426d9884a6156a95263cd73050bdbfe85946af317f4ee37fd1c24`变为
`6e6d8101632880b8319191bfb2d9bc10b12747eb3d95718d70559cc2661ad511`，MCP摘要从
`3590536db0dd021fbf208ca37b12a5a0378d9928f1f27b2ec0856bb2823bc740`变为
`a49fecaff31acd3e1f7b8550161aeb3ec0729b28bbfcfeaf8618dcdee3a65da8`。
因此不能证明各运行时阶段消费了production阶段选中的同一制品。第九根保持失败，
不原地续跑、不刷新期望摘要、不与本地专项拼接。

## 实现核验

实现按[ADR-0503](adr/0503-sealed-production-artifact-consumption-contract.md)拆为四层：

1. 封存器从本次Cargo JSON选择的精确路径复制两个制品，验证复制期间源身份稳定，
   `fsync`成员、清单、目录及父目录后原子发布只读目录。
2. 闭合清单绑定source tree、逻辑名称、规范相对路径、长度、模式和SHA-256；验证拒绝
   未知字段、额外成员、链接、路径漂移、模式/长度/摘要漂移和非规范绝对入口。
3. 共通resolver在显式模式要求路径与摘要成对提供、先验证再返回且不调用Cargo；默认
   模式保留开发时“构建并从本次Cargo JSON选择”的行为。
4. L3消费闭合器要求固定阶段集合分别提交daemon/MCP收据，拒绝缺失、重复、额外、
   畸形、超限及不匹配的路径或摘要。

所有新增实现文件均小于400行；运行时脚本只接入共通resolver，没有复制封存逻辑。

## 自动化结果

在持久仓库目录、Rust 1.98.1和`/usr/local/gcc-14.2.0`下取得：

| 范围 | 结果 |
| --- | --- |
| 封存器正反合同 | 10通过/0失败 |
| 产品resolver合同 | 通过；显式成功路径证明Cargo零调用 |
| 端到端封存产品流 | 通过 |
| Retention控制静态合同 | 26通过/0失败 |
| 完整gate-tools | 退出0 |
| architecture、formal-docs、Bash语法和diff check | 全部退出0 |
| production all-features真实构建 | 退出0；Cargo JSON SHA-256 `c537019503f6147413fd6c878a9e188243c2605d3666926011af101546cfb5aa` |
| 同一封存daemon真实E2E | 退出0；source pressure与完整E2E通过 |
| 同一封存MCP合同 | 25单元及全部Retention/stdio组合通过；规定性能项1项忽略；严格检查和协议门禁退出0 |
| 结束后重新验证封存目录 | 退出0；清单及两个制品摘要不变 |

本次封存清单SHA-256为
`a7c70acfaed91290eab13941d3fc8c97ebc33d6f252161ad99dfd1109ce1f5ba`：

| 成员 | 字节 | SHA-256 |
| --- | ---: | --- |
| `cogniviumd` | 26,344,392 | `0f91a17a91c21ba11390d1ade8faeaad80b38eb3b985b8ca4ae227f87238430c` |
| `cognivium-mcp` | 8,797,768 | `6f7724e15acbf29fc59573f88c455851e1a704c98f3b72329f8622ee76cff032` |

首次在受限sandbox执行daemon E2E时，loopback bind返回权限拒绝，产品未进入ready；
在获准的同机loopback边界使用完全相同的封存daemon重新执行后通过。该记录用于区分
环境能力与产品结论，不把失败尝试删除，也不把两个执行拼成远程L3。

## 开放门禁

本记录只证明ADR-0503实现和真实制品定向消费，不关闭软件L3。下一步从包含本记录的
冻结tree建立第十个全新远程持久根，自setup顺序运行完整链，所有规定运行时阶段必须
提交同一封存制品的闭合收据。原生ARM64执行、双向格式互换、物理HDD、规模/质量、
RSS/P99、干扰、断电、安全和长稳仍独立开放；`execution_ready=false`。
