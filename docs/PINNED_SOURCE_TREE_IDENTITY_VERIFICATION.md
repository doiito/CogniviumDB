# 固定源码tree身份合同验证

- 日期：2026-10-13
- 设计提交：`955d5b3d2f3a074fab0b5998048e7e1550cf8c87`
- 实现提交：`263a6e10237b743f2053438442935677372673b8`
- 实现tree：`edfa4bd79fdea43b222acc6acf5e7beafa75bd0d`
- 状态：本地L1/L2及远程持久盘定向验证通过；第九个全新远程软件L3待执行
- 执行就绪：`false`

## 第八个远程L3终态

第八根从冻结source revision `2240847019138b331d4032040c9a027367cc00dd`、
source tree `264c4ade364a9a59254a943f7ea930ba54c1690f`及产品revision
`0a3276ed3e63a9206b52e59da084f2ed73a6b93c`、产品tree
`10ed28cd23686ea89f3bc59e2bd0ead8bc90423c`开始，稳定准入182秒。它完整通过
preflight、双向loopback、fmt、architecture、formal-docs、gate-tools、严格Clippy、
workspace build/tests、ARM64交叉、production构建/制品、五SDK、C ABI、MCP合同、
五SDK daemon E2E、Retention控制和publication fault矩阵。

`legacy-writer`在1秒内退出1，唯一错误是
`legacy writer gate requires the exact clean pinned source`；runner随后fail-fast，未执行
八配置daemon、MCP E2E和final verify。该根终态仍为失败，不能由前缀或本报告的定向
成绩改写。`stages.log` SHA-256为
`83d8ce9d228f969a068241f7ac127e92430d1f0fccc1c1fe63b1a3bec608f5b9`，封存清单
SHA-256为`f12b362edd8e275fe1038e3483d68d9b5e746dc73184274c26b885dbaf20df0c`。

## 根因与合同

冻结legacy checkout的HEAD是最小可复现bundle产生的snapshot commit
`b31728dc60ca74b703e9af20e5e4ecc0ea73cc58`，而来源revision是
`3bc7c7e4275966c463da8f0452c25e3284d5ea40`。两者提交envelope不同，但
`HEAD^{tree}`都对应固定tree `137fae0a2f759be5ce398e94abfe27ce3e68b901`；legacy
worktree的tracked/index/untracked/ignored状态输出为零字节。最小bundle不携带来源
revision对象，其SHA-256为
`4fe066bccea67f2959b55a8cb56b5688dac13eb3aa66a380a32a08bc3f1d4580`。

因此失败不是旧源码、`Cargo.lock`或WAL行为漂移，而是runner按内容tree接受snapshot，
legacy脚本却按commit ID拒绝的身份合同不一致。ADR-0502冻结以下规则：可执行输入身份是
精确Git tree和完全clean的成员集合；commit ID只保留为来源元数据。gitlink以及tracked、
staged、untracked或ignored污染均失败关闭。

## 实现与本地验证

新增共通`scripts/verify-pinned-source.sh`，只读验证40位小写期望tree、Git目录、
`HEAD^{tree}`、全部worktree成员及gitlink；不checkout、clean或修改调用者目录。
`test-wal-legacy-writer.sh`继续内置固定来源revision和tree，改为调用共通验证器，并在
成功行同时记录两者。`test-gate-tools.sh`纳入持久`target/gate-tools`自测。

自测覆盖原commit与相同tree空提交alias通过，以及错误/非法tree、tracked、staged、
untracked、ignored、gitlink、普通目录和普通文件拒绝。新增自测、完整gate-tools、
architecture和formal-docs均在本地退出0。

## 远程定向复验

复验根、`TMPDIR`和Cargo target都位于持久ext4。输入是第八根的独立源码snapshot与
legacy snapshot；四个实现文件逐一校验SHA-256与`263a6e10`一致，不复用第八根的构建
目录或通过结果。

| 门禁 | 结果 | 证据SHA-256 |
| --- | --- | --- |
| snapshot alias实际tree验证 stdout | 退出0 | `cf042fe73dc23e3393c4322d47b42c436362a931ef6032b2005466a814a55d20` |
| snapshot alias实际tree验证 stderr | 空 | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| 身份合同自测 stdout | 退出0 | `e225e245271eb12db5b2e93c879994b31fa02e820fdc106e0e58ad3786bb1f52` |
| 身份合同自测 stderr | 空 | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| 完整gate-tools stdout | 退出0，34秒 | `1a1d7f20056a52d6d3ba9c4ff6b5364e49d35eb140449f0f82b5f6239857d3aa` |
| 完整gate-tools stderr | 成功摘要 | `a1320f73a5b1dd92d9b6cc2dd1d6b7ca9e47face48ba9e219077e4819c50b4a4` |
| 真实legacy writer stdout | 退出0，377秒，1/0/0 | `ec3f923dd59bb5d820a7569f72a032e6b8d5aa1d116c5d6709eb75e4b7e10516` |
| 真实legacy writer stderr | 正常编译日志 | `9a9fa24181989e55d6f85a7b4fa6ee5738b40544137882b93eb401c2d654f4d2` |

第一次定向调用误把由runner以`bash`执行、模式为0644的脚本直接当可执行文件启动，因
`Permission denied`退出126；stdout为空，stderr SHA-256为
`17b0b72c93c7758f89037f465ee8df882f22946f11d63536714a05ba6ef659a6`。这是定向harness
调用错误，已原样保留，不能算产品失败或通过。随后使用与生产runner相同的
`bash ./scripts/test-wal-legacy-writer.sh ...`完成上述377秒有效复验。复验后legacy
worktree状态仍为零字节，证明验证器及writer没有污染固定输入。

## 验收边界

定向验证关闭commit-envelope误拒绝，但不构成完整软件L3。必须从包含实现和本记录的
冻结源码制作第九个全新根，从setup、哈希、稳定准入和全部阶段重新执行，不得续跑
第八根。完成前`software_l3_pass=false`、`execution_ready=false`。原生ARM64执行、
双向格式互换、物理HDD、规模/质量/RSS/P99、安全、断电和长稳非功能门禁仍开放。
