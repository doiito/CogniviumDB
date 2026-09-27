# 向量分区模型文件验证记录

日期：2026-09-28
状态：规范envelope/流式emitter/零复制inspect complete；format 1.3 producer接线未完成

## 已交付

- 独立`partition_model`模块与固定256字节little-endian header；只接受L2/Cosine分区模型。
- header绑定provider ID、provider format、implementation、dimension、metric、build seed、partition count、
  训练上限/迭代、training/sample计数、locality-key宽度及私有artifact长度/摘要。
- body规范为provider ID、implementation、私有artifact连续拼接；完整body BLAKE3、artifact BLAKE3、
  header CRC、精确EOF和全零reserved共同覆盖文件全部字节。
- `PartitionModelFileEmitter`共享持有artifact，按header/identity/artifact顺序写出，不构造第二份完整文件；
  声明精确字节数并执行consume-once语义。
- `inspect_partition_model_file`在验证全部完整性层后重建typed identity/spec/shape，artifact以原文件slice借用，
  不产生第二份payload；同时计算完整规范文件BLAKE3，供partition-directory和point-route跨文件绑定。

## 自动验证

4项定向测试使用真实portable partition provider训练模型，验证envelope写出、零复制slice、provider模型重开
及assignment。L2与Cosine两个文件的每一个byte分别翻转后均失败关闭；另覆盖错误provider format、shape
长度、artifact摘要和不支持metric，以及emitter二次消费。跨x86-64/ARM64固定fixture文件BLAKE3为：

```text
4fa65f35d32d965c8b4164bbd3a2f61d41d7c4860a0c6be069e60d545cf24db6
```

整个paged-vector crate为151项通过、2项库内介质测试按环境显式忽略；strict Clippy、ARM64纯Rust交叉
编译、架构与正式文档门禁通过。

## 未完成边界

该结果不表示format 1.3可发布。下一步须把模型emitter纳入Store-owned workspace final写入和精确容量/
生命周期计划，随后完成final重开、registry/config身份比较、locality run、双数据、partition-directory、
point-route及跨文件full scrub的原子组合。ADR-0303版本硬闸继续关闭。
