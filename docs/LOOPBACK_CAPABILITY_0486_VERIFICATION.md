# ADR-0486本机loopback能力资格验证

- 日期：2026-10-11
- 设计：[ADR-0486](adr/0486-loopback-capability-qualified-software-l3.md)
- 控制HEAD：`ddb543e91980029ea9ce20fece3d9b66fdfcea93`
- 结论：冻结程序在获准本机loopback边界一次6/6通过；允许设计中的新L3批次

唯一证据根为
`target/verification/adr-0486-qualification/loopback.800rSjvx`。runner
SHA-256为
`b0b20889347a0ccff3e2f950b961fe391035a8e8b106f734224c0908806f69f0`；
复用的`http_contract-504e94ed38f19136`程序SHA-256严格等于0485冻结值
`3df938c07ab6a06081ca800667242983d5bc4016f838345eb8905a4591d57154`。
产品候选仍为`17ee06f8`，控制tree为`3292cdf2`，非文档内容零差异。

14:30:57 UTC启动。预检记录可用212,793,016,320字节，I/O PSI full
avg10/avg60为0/0.17%；证据/TMPDIR位于持久ext4。随后在无固定端口上完成
bind/listen/connect/accept及单字节双向往返。冻结程序完整运行六项，0.15秒
取得6通过/0失败/0忽略，runner于14:31:01 UTC退出0；capacity guard最低可用
212,792,987,648字节。

stage journal、loopback输出、测试stdout/stderr的SHA-256依次为
`91c05de1630b6d5d0e66f395bb6d9642d93e11d13034e177bbc6913ed0b7ad98`、
`82fd574ad932b9a046b0f3538b6be2844b58a903b6e51878d4525a2176049e1e`、
`4af8ac85fd77c04684e9f19fb00832d409e606693c5613456ec5a7869e0443c5`、
`3ab5408c27dcc19e2d88c206a41af39aa43e9e1e4190acac321b4ccb8de8f295`。
终态manifest校验通过，结构化摘要见
[loopback-capability-0486.json](evidence/loopback-capability-0486.json)。

本结果证明0485的六项失败属于执行能力边界，不是HTTP业务断言失败；它不改变
0485的失败，也不等于workspace或软件L3通过。未重编译、未过滤、未指定测试
线程、未上云、未使用`/tmp`。下一步只能新建完整B批次，全部软件阶段从头执行。
