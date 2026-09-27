# Point Route派生Spool验证记录

日期：2026-09-28
状态：独立wire/writer/cursor complete；复合seekable scratch未完成

## 已交付

- 固定128字节little-endian header绑定point-route identity与FP32文件BLAKE3的组合摘要、record/body/file计数、
  最大key/value/frame宽度和body BLAKE3；header CRC与全零reserved覆盖全部其余字节，空输入表示唯一。
- 32字节frame header分别绑定总长、key/value长度、key/value CRC及frame-header CRC；payload直接复用既有规范
  point-route External Sort key/value，不创建第二套locator语义。
- body writer逐记录写入调用方输出，只保留计数、最大值和BLAKE3状态；所有长度与计数使用checked算术。
- cursor从任意受治理source子范围顺序读取，先验证header和调用方身份，再逐frame限制分配、验证CRC、规范
  decode/re-encode，最后核对record count、body bytes、body摘要和精确EOF。结束后重复读取稳定返回`None`。
- 非空value宽度固定为既有48字节wire，key和frame受全局字符串上限约束，伪造大长度不能诱导越界分配。
- frame encoder已与输出介质解耦，独立spool和后续页级交错复合scratch共享同一CRC/摘要实现。精确复合计划从
  FP32 data plan、Point Route shape和身份计算route body、block、总scratch bytes以及一页route buffer峰值，
  并复核record、最大ID、模型摘要、layout摘要和FP32文件长度；篡改计划失败关闭。
- 顺序复合emitter写出固定header、规范FP32 data header、逐页`block header + page + route frames`及固定footer；
  每页只保留一个受计划约束的route buffer，FP32页只编码/压缩一次。footer绑定FP32文件、page-region、route body
  和完整block-region摘要，实际总字节必须精确等于计划。
- 全语义reader先验证header/footer和嵌入data header，再逐block复核ordinal/offset/count/CRC、生产page decoder、
  规范route frame以及每条locator对authority typed key/source commit的反向对应，最后核对四类摘要和精确EOF。

## 自动化证据

真实FP32最终页派生的93条point route经流式spool写入后由`ArtifactByteSource`完整重开，逐条typed record与
locator相等；相同来源再生成多block复合scratch并完成全语义readback。覆盖唯一空spool/空复合scratch、错误
FP32摘要、header全部bit翻转、复合header/data header/block/page/route/footer损坏及末字节损坏。
固定fixture header的跨架构BLAKE3为：

```text
39eb5b75b644077ae3d79b42c76166f6ba0043dcd0c406dad5b00d8bb7e076a1
```

同一真实多block fixture的复合header跨架构BLAKE3为：

```text
b689c3ef1e841bc5b848f610eef17ffe460986837a480f4926e602f5303db3d2
```

## 未完成边界

本记录已证明spool子格式、复合容量计划、顺序emitter和语义reader。下一步须实现精确workspace生命周期、FP32
extraction final、route cursor到Point Route External Sort/tree的持久E2E及故障矩阵。完成directory、跨文件
FullArtifact scrub、查询与双原生/物理HDD门禁前，format 1.3不可发布。
