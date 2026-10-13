# ADR-0504：封存制品模式不受进程umask影响

- 日期：2026-10-13；状态：Implemented / local targeted passed / source-mode gap superseded by ADR-0505
- 承接：ADR-0503、第十个全新远程软件L3的`gate-tools`失败
- 范围：封存文件模式的确定性创建与回归；不改变数据库格式、API、索引或产品行为

## 问题与实证

第十个全新远程根绑定candidate revision
`f80ade3a8d71c60609c8c41afcba9764624b0ea9`、source tree
`768a8c704bb7d4f431e6615e639149c0c0e6cb23`以及产品revision
`eddfb335466a4748bc5425ba3b27d67662921ac2`、产品tree
`f94838491309c46108ab09a63baeaec060dba383`。它从全新runtime/evidence执行并通过
setup、150秒稳定准入、preflight、loopback、fmt、architecture和formal-docs。

`gate-tools`在37秒退出1：封存合同10项中3项通过、7项在建立fixture时失败，错误均为
`sealed artifact does not match manifest: cognivium-mcp`。整根随后以退出1终止，
没有进入Clippy、workspace、交叉、production或运行时阶段。`stages.log`、
`gate-tools.stdout`和stderr的SHA-256分别为
`0a858da159c5dbbe3410325b2e512e059f3330330023b8fe11da6fb430be82ae`、
`e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`和
`0da5273460fd7439dd6085125813dc0b009666cbe4a9898e640b28de310120e2`。

根因是封存器以来源可执行位计算期望输出模式`0555`，再把该模式直接传给
`os.open(O_CREAT)`。POSIX创建模式会被进程umask过滤；远程runner按安全基线使用
`umask 077`，实际成员因此为`0500`，而清单仍记录`0555`。立即自校验检测到真实模式
与清单不一致并正确失败。本地在`umask 022`下通过只是环境覆盖不足；以
`umask 077`运行同一10项测试可稳定复现7项错误。

## 决策

1. 输出文件仍以`O_CREAT|O_EXCL|O_NOFOLLOW`创建并保持fd打开；创建成功后必须对该
   fd调用`fchmod(expected_mode)`，随后才复制、校验来源稳定性并`fsync`。不得通过
   临时改变进程级umask修复，因为umask是进程共享状态，在多线程或嵌入式调用中会
   产生竞态并影响无关文件。
2. `expected_mode`继续只保留来源的读/执行位并去除全部写位；`fchmod`不是放宽权限，
   而是把清单声明的确定性只读模式落实到已通过`O_NOFOLLOW`打开的同一inode。
3. manifest文件不作为可执行发布成员，但也应在已打开fd上显式`fchmod(0444)`后
   `fsync`，避免清单自身权限受环境umask漂移。目录仍在成员和清单耐久后显式设为
   `0555`并原子rename。
4. 自动化必须在隔离子进程中至少覆盖`umask 022`、`077`和`777`，断言封存结果、
   manifest模式及两个成员模式完全一致；保留篡改、额外成员、链接、摘要、收据等
   既有负例。测试恢复调用者原umask，不在同进程并行修改全局umask。
5. 第十根保持失败终态，不修改远端源码或原地续跑。修复、专项、完整gate-tools和
   本地真实制品复验通过后，从包含实现与记录的新冻结tree建立第十一个全新远程根。

## 模块与安全边界

修复仅位于封存器的低层文件创建函数：调用方、resolver、运行时E2E和L3收据协议均
不感知umask。使用fd级`fchmod`消除路径替换窗口，不新增unsafe代码，也不依赖平台
特定扩展。任何`fchmod`或`fsync`错误都必须使封存失败并清理未发布staging目录。

实现前`software_l3_pass=false`、`execution_ready=false`。即使后续软件L3通过，
原生ARM64执行、双向格式互换、物理HDD、规模/质量/RSS/P99、安全、断电和长稳等N门禁
仍保持开放。

## 实现与当前证据

- 设计提交为`dbc2fe63`（tree `71d24e30b881996b5405f167db6b54b933b98dc8`）；
  实现提交为`27acbeb5`（tree `8ce13df3dc7af087e87649bc18193fbd1fd640a9`）。
- staging创建后显式`chmod(0700)`；制品和manifest均在已打开fd上显式`fchmod`，随后
  写入并`fsync`。验证器新增根目录`0555`及manifest `0444`的闭合检查。
- 封存合同现为11项，默认和外层`umask 077`分别11/11通过；专门子进程合同覆盖
  `022/077/777`。完整gate-tools在`umask 077`下退出0。
- 同一批真实production daemon/MCP在`umask 077`下重新封存、验证退出0；目录和两个
  成员均为`0555`，manifest为`0444`，两个内容摘要与ADR-0503记录完全一致。

详细证据见[验证记录](../SEALED_ARTIFACT_UMASK_VERIFICATION.md)及
[结构化摘要](../evidence/sealed-artifact-umask-0504.json)。这些结果关闭第十根暴露的
专项L2，但不改变其失败终态；第十一个全新远程根仍须从setup重跑完整软件链。

## 后续审计勘误

第十一个全新远程根随后完整退出0，但后置inode审计发现其Cargo来源和封存成员均为
`0500`。本ADR的实现消除了“目标创建再次应用umask”，却仍以来源模式推导目标模式；
本地真实制品来源恰为`0755`，所以当时`0555`结果不能证明来源模式独立。旧结果和摘要
保持其历史语境，不再作为规范化发布模式的充分证据。缺口、修复和第十二根要求见
[ADR-0505](0505-canonical-sealed-executable-mode.md)。
