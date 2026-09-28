# 向量分区模型文件验证记录

日期：2026-09-28
状态：规范envelope/流式emitter/零复制inspect、Store-owned readback及六文件组合producer complete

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
- 独立workspace计划精确声明零scratch、一个final文件及模型文件字节；final写出后立即通过range source重开，
  以64 KiB固定窗口顺序重算artifact/body/完整文件三个BLAKE3，并比较provider identity原字节、规范header、
  Artifact长度/摘要和emitter收据，不随模型大小分配第二份文件。
- `PartitionModelFilePlan`把identity/spec/shape/summary与artifact retained bytes、64 KiB验证窗口冻结为可复用
  规范计划；六文件组合producer要求两份data、Point Route及Partition Directory均绑定完整模型文件摘要，并在
  模型final存活期间计算后续workspace和memory峰值。

## 自动验证

5项定向测试使用真实portable partition provider训练模型，验证envelope写出、零复制slice、provider模型重开
及assignment。L2与Cosine两个文件的每一个byte分别翻转后均失败关闭；另覆盖错误provider format、shape
长度、artifact摘要和不支持metric，以及emitter二次消费。跨x86-64/ARM64固定fixture文件BLAKE3为：

```text
9e7a3e3cb4bd930238db61440201ede84c6a8b8193887dd7e91d05f1ae1751ec
```

真实持久文件系统上的`LocalArtifactStore` E2E另验证精确容量预留、Store-owned final、写后range readback、
完整验证收据、单文件Manifest原子安装及发布后range重开；I/O收据证明一个final write、一个final open和
有界分块读取。当前paged-vector crate为201项通过、2项库内介质测试按环境显式忽略；strict Clippy、
ARM64纯Rust交叉编译、架构与正式文档门禁通过。

## 未完成边界

该结果不表示format 1.3可发布。模型已与双data、Partition Directory和Point Route进入同一个组合容量/生命周期
计划；发布snapshot的registry/config身份比较、assignment重算和六文件FullArtifact scrub已由ADR-0314/0315完成。
partition query、Provider/Engine restart、external build、backup/restore与完整软件组合故障矩阵均已接入；双原生与
物理介质非功能门禁未完成，因此默认格式硬闸继续关闭。
