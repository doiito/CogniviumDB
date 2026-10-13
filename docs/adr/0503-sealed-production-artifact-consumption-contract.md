# ADR-0503：封存生产制品与精确消费合同

- 日期：2026-10-13；状态：Implemented / local targeted passed / remote L3 pending
- 承接：ADR-0502、第九个全新远程软件L3的最终校验失败
- 范围：生产二进制封存、显式消费和L3证据编排；不改变数据库格式、API或产品行为

## 问题与实证

第九个远程根绑定source revision
`5a773bed2b0ddf5ec1fbf9920024e85a8c511b3c`、source tree
`15a481581cc0738113707cc2af5e7b9c0962d62f`以及产品revision
`263a6e10237b743f2053438442935677372673b8`、产品tree
`edfa4bd79fdea43b222acc6acf5e7beafa75bd0d`。它从全新持久ext4根执行并通过：

- preflight、loopback、fmt、architecture、formal-docs和gate-tools；
- 严格Clippy 220秒、workspace build 612秒、workspace tests 757秒；
- ARM64交叉223秒、production build 8,013秒及production artifact解析；
- client SDK 196秒、C ABI 600秒、MCP合同240秒及五SDK E2E 486秒；
- Retention控制716秒、publication fault矩阵1,007秒及legacy writer 123秒；
- 八种daemon配置E2E和MCP E2E。

`final-verify`随后在5秒内退出1，整根终态为失败。唯一失败是
`production-artifacts.sha256`中的两个Cargo输出路径不再匹配：

| 制品 | production build后封存摘要 | 后续门禁后的摘要 |
| --- | --- | --- |
| `cogniviumd` | `3bdb75d095d426d9884a6156a95263cd73050bdbfe85946af317f4ee37fd1c24` | `6e6d8101632880b8319191bfb2d9bc10b12747eb3d95718d70559cc2661ad511` |
| `cognivium-mcp` | `3590536db0dd021fbf208ca37b12a5a0378d9928f1f27b2ec0856bb2823bc740` | `a49fecaff31acd3e1f7b8550161aeb3ec0729b28bbfcfeaf8618dcdee3a65da8` |

`client-sdk-e2e`和`check-mcp-server`均调用共通Cargo artifact helper；该helper的正确
语义是先用目标package/profile重新构建，再从本次Cargo JSON中选择制品。L3却把
Cargo target目录中的可变路径误当作已封存发布对象。后续门禁以不同package/feature
闭包合法地重新链接同名路径，最终摘要检查因此正确失败。

这不是业务测试失败，也不能通过在最终时刻重写期望摘要关闭。那样只能证明“最后一次
构建的文件自洽”，不能证明所有socket/E2E阶段消费了最初选定的发布制品。
第九根`stages.log` SHA-256为
`db45605bf2d7d8edcb62f2216b70d367fe42b7269682f854c062fc4f6351cdc8`；
`final-verify.stdout`与stderr的SHA-256分别为
`e59f34a07fbca392f0641613c339f7e14e82be8046d99f56fcba02f97f297128`和
`c62eda18ff7bbc5ac377334a6c38b6704c6d5a78cdb33be80f3adb9916308350`。

## 决策

1. production build成功后，按该次Cargo JSON解析精确daemon/MCP路径，将每个文件
   逐字节复制到一次创建的封存目录。封存实现必须拒绝符号链接、非普通文件、相同输入
   与输出、已存在目标、名称碰撞及部分成功；文件与目录完成`fsync`后才原子发布。
2. 封存清单使用稳定、闭合的机器可读格式，至少绑定schema、源码tree、逻辑名称、
   规范相对路径、长度、可执行模式和SHA-256。验证器拒绝未知/重复/缺失成员、绝对或
   穿越路径、额外目录成员、链接、长度/模式/摘要漂移及截断清单。
3. 共通artifact resolver增加显式外部制品入口。显式路径必须是绝对、规范、非链接的
   可执行普通文件，并同时提供期望SHA-256；验证通过时绝不调用Cargo或回退到target
   目录。未提供显式入口时保留现有“构建后从本次Cargo JSON选择”的开发体验。
4. `check-mcp-server`、五SDK E2E、普通daemon E2E、MCP E2E及Retention控制门禁接入
   resolver。L3必须向这些运行时阶段传入同一封存daemon/MCP及其摘要；任何一项重新
   解析可变Cargo输出均为编排失败。编译/Clippy/FFI等构建型门禁可继续构建，但使用
   独立target目录，不获得修改封存目录的路径。
5. 每个消费阶段在启动业务进程前输出逻辑名称、摘要和规范路径收据。最终校验重新验证
   封存清单，并核对所有必需阶段的消费收据都指向同一逻辑成员和摘要；不得只比较可变
   Cargo路径，也不得以mtime或“同一源码大概率可复现”替代内容身份。
6. 正反自测覆盖源文件后续改写不影响封存副本、封存成员篡改、清单篡改、额外成员、
   链接、路径穿越、部分显式环境变量、错误摘要、不可执行文件以及显式成功时Cargo零
   调用。测试目录位于持久仓库`target/gate-tools`，不使用`/tmp`。
7. 第九根保持失败终态，不续跑或把通过前缀拼接为L3。实现及定向验证通过后，从包含
   实现和验证记录的新冻结tree创建第十个全新根，自setup重跑完整顺序链。

## 模块边界

- 封存器只负责不可变副本、清单和耐久发布，不解析产品协议。
- resolver只负责已声明制品的身份验证与选择，不决定L3阶段顺序。
- 各E2E脚本只消费resolver返回的路径，不自行解释封存清单。
- L3 runner负责一次封存、显式注入、消费收据聚合和最终闭合校验。

该拆分避免把远程runner特例散落到SDK、MCP和daemon脚本中，也允许后续为CLI、共享库
或其他发布成员复用同一封存协议。

## 验收边界

本ADR关闭的是“可变Cargo输出路径被误当作发布对象”的证据链缺陷。它不要求不同
feature闭包产生bit-identical二进制，也不允许用封存副本绕过编译/测试。完整L3必须
证明同一封存制品被所有规定运行时门禁实际消费。

实现前`software_l3_pass=false`、`execution_ready=false`。即使第十根软件L3通过，
原生ARM64执行、双向格式互换、物理HDD、规模/质量/RSS/P99、安全、断电和长稳等N门禁
仍保持开放。

## 实现与当前证据

- 设计提交为`b7aa3eac`（tree `e476e7754e4de801089f16eb71f633a54eab83ae`）；
  实现提交为`eddfb335`（tree `f94838491309c46108ab09a63baeaec060dba383`）。
- `scripts/lib/sealed_artifacts.py`实现原子封存、闭合清单、逐成员身份验证、字段解析
  及消费收据闭合；`scripts/lib/product-artifacts.sh`实现默认Cargo选择和显式路径+摘要
  两种互斥模式。生产构建封存和L3最终闭合分别由独立薄脚本承接。
- 共通resolver已接入MCP合同、五SDK E2E、daemon E2E、MCP E2E、可移植备份和
  Retention控制门禁。显式模式在启动进程前验证规范路径、普通可执行文件和摘要，
  不调用Cargo，并在stderr写出精确消费收据。
- 本地持久仓库目标目录的production all-features真实构建退出0；其daemon/MCP被封存
  为26,344,392/8,797,768字节，SHA-256分别为
  `0f91a17a91c21ba11390d1ade8faeaad80b38eb3b985b8ca4ae227f87238430c`和
  `6f7724e15acbf29fc59573f88c455851e1a704c98f3b72329f8622ee76cff032`。
  同一封存daemon的真实loopback E2E和同一封存MCP的完整合同均退出0，结束后重新
  验证清单及摘要无漂移。
- 正反自测10项、resolver自测、封存产品流、26项Retention静态合同、完整gate-tools、
  architecture、formal-docs及差异检查均通过。受限sandbox中的首次loopback运行因
  `TcpListener`权限拒绝未启动产品，随后在获准的同机loopback边界使用同一摘要制品
  通过；该环境拒绝不计产品失败或通过。

详细命令和边界见[验证记录](../SEALED_PRODUCTION_ARTIFACT_VERIFICATION.md)及
[结构化摘要](../evidence/sealed-production-artifact-0503.json)。本地专项只关闭实现
L2，不把第九根拼成L3。第十个全新远程根必须从setup开始并取得完整消费收据闭合后，
方可改变`software_l3_pass`。
