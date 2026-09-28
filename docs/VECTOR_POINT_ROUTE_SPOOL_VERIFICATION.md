# Point Route派生Spool验证记录

日期：2026-09-28
状态：复合wire/emitter/cursor、Store-owned双final流水线与workspace故障矩阵 complete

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
- FP32 extraction emitter以consume-once顺序复制规范data header和已编码page，不解压、不重编码，并复核block链、
  page CRC、FP32/page摘要与精确EOF；route cursor则每次只保留一个page及其frames，解码并完成逐locator语义证明，
  消费到EOF后才核对FP32/page/route/block四类摘要并向External Sort报告完整结束。
- 组合pipeline plan把复合scratch、FP32 final、Point Route sort/tree scratch与final copy的真实并存阶段取峰值，
  冻结scratch bytes/entries、final bytes/files、workspace和内存。持久`LocalArtifactStore` E2E已完成复合scratch→
  FP32 final语义重开→Reject-duplicate External Sort→tree scratch/final双scrub→全部scratch回收与原子Manifest发布。
- 测试专用透明workspace装饰器不改变生产接口，自动发现成功路径的全部真实workspace调用，并在每个调用前分别
  注入error、panic和独立进程退出；每个点均证明generation不可见、Store重开可协调私有状态，随后同generation
  可完整重试。Store外层fsync/rename阶段继续由共通发布内核的全边界矩阵覆盖。

## 自动化证据

真实FP32最终页派生的93条point route经流式spool写入后由`ArtifactByteSource`完整重开，逐条typed record与
locator相等；相同来源再生成多block复合scratch并完成全语义readback、无重编码FP32抽取和流式route读取。
覆盖唯一空spool/空复合scratch、错误FP32摘要、header全部bit翻转、复合header/data header/block/page/route/footer
损坏及末字节损坏。持久E2E用93条全局唯一route强制17条/run产生多轮外排并校验scratch写入/删除守恒。
固定fixture header的跨架构BLAKE3为：

```text
5175fb92dec3c0d44feb5ac3102abd4c894dad89f7b7d0ae089b296697aa9040
```

同一真实多block fixture的复合header跨架构BLAKE3为：

```text
abb24370e697872d6a2afa7a4929f19c4a137bd17bcb30773f5edaaa276b1cbb
```

## 未完成边界

本记录已证明spool子格式、复合容量计划、双cursor、完整Store-owned双final生命周期及其workspace调用故障原子性。
量化data、partition directory与partition model现已由ADR-0312/0313纳入同一generation plan，发布后跨文件
FullArtifact scrub由ADR-0314完成。查询、百万级RSS与双原生/物理HDD门禁仍开放；在此之前format 1.3不可发布。
