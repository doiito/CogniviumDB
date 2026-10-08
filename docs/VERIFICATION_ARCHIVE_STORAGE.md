# 本机验收程序无损归档

2026-10-09，持久盘可用8,223,158,272字节，低于8GiB保护线，未启动编译。
经批准，只将本项目下5个已确认terminal、原SHA核实一致的历史程序副本gzip
归档；约释放1.84GB。完整测试数据、源码摘要、失败日志及其他工作树不删除。
随后对每个gzip流解压计算原SHA，均一致；对应原字节与程序身份仍可无损恢复。

路径均相对feat/retention-runtime-spi工作树的target/verification/。

| gzip文件 | 解压后原SHA-256 | gzip SHA-256 |
|---|---|---|
| adr-0421.bound-domain-process.AGDulDtJ/engine-tested.bin.gz | 67f17ba19d7dcafdc6fec750b8a347156cbb9d4641b27b272a32c96f503447bf | 8b1e2a0ed4962162740842524d6946c21c4172f034dfa3cf15ead61c779fcd22 |
| adr-0422.root-owner.3c8VDIfB/engine-tested.bin.gz | 2f1affa01141bec90c2209adc9a146a55ba121de2d95ff35f4f3126fd106f6ab | 627c4590b51b794f0d2542c32361cc439aca64b3ecf38bc8464f4f18fba92310 |
| adr-0423.owned-sweep.R2Z0WbEu/engine-tested.bin.gz | 08f586a6e2e83d66e59c568d35c5403ffaae8f2241cba1b8fbeae4e05dde14a2 | 158729a30adae95825bddcb9728dd6a470b18726661e2bfe7bf15fcf460589ac |
| adr-0424.cli-completion.K77m6qdZ/daemon-tested.bin.gz | a39f4f9c2616a6701be3624b408b3bab85d86972710094d95249f8e0db7e793f | 8b882fcbf3238cdddb7a0f650b1784131def54054bd83e0942482c2410d64ae2 |
| adr-0424.cli-completion.K77m6qdZ/cli-tested.bin.gz | 081480b8e5fec5aa1a03f0ea658fb4c25c9c37fa20d68b006612f39f011d10c2 | 2d9a285bcc6bb335be74b88faf0dbb07b8d51308a31948bd1c4c9a56eb5ae839 |

可用gzip -cd检查原SHA，或在容量允许且原.bin不存在时执行gzip -dk恢复。
gzip哈希与原程序哈希是不同身份，不把压缩后的字节当作测试执行程序；旧
证据仍绑定原程序。归档不会使历史失败转绿，也不重写原stages/receipt。
其他未列程序仍保留原.bin；本记录不表示整产品或发布制品已正式归档。
