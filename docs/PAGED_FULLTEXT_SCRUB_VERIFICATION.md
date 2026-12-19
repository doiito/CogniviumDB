# 分页全文 FullArtifact 校验记录

## 能力与正确性

[ADR-0132](adr/0132-paged-fulltext-deep-scrub.md)的实现把管理校验与普通打开分开。管理`scrub`先以
256 KiB有界缓冲重算Manifest及三文件BLAKE3，再对directory branch区、leaf区和data区分别前向扫描。
所有页都验证format shape、IEEE CRC、压缩膨胀上限、encoded/decoded长度和CRC；目录与数据使用常量
内存摘要绑定完整locator和统计，倒排记录与document term map另作语义关系证明。任何一层失败都不会
返回部分健康。

自动测试已覆盖：

- 空制品及Raw、adaptive LZ4-fast、adaptive Zstd-level1；
- 30,000 entry多branch目录的branch/leaf双区覆盖、严格顺序、CRC与完整计数；
- 全部term/document页解码、跨页posting顺序、tenant统计、source watermark与关系一致性；
- 发布新Manifest后仍含页损坏的制品必须由深扫拒绝；I/O预算不足在下一次读取前失败，内存reservation归零；
- Engine generation构建、激活、`Database::verify`报告3 files与`FullArtifact`、overlay、重开及备份恢复。

CRC统一经过进程级策略分派：x86-64可选PCLMULQDQ路径，little-endian ARM64可选CRC指令，均以portable
IEEE实现自检并在auto策略下安全回退。页codec沿用版本化Raw/LZ4-fast/Zstd-level1注册表；解码前先验证
声明尺寸和膨胀上限。深扫没有自建unsafe SIMD，也没有默认启用`io_uring`或Direct I/O。

## 持久盘 smoke

2026-09-14在`${TEST_BLOCK_DEVICE}`的ext4 `${PERSISTENT_DIR}`执行production profile、1,000文档、每case一个样本的harness
smoke。运行时报告CRC backend为`x86_pclmulqdq`。结果如下；单位为毫秒，逻辑读取包含一次全文件强摘要
和一次目录/数据语义扫描：

| 数据 | codec | artifact bytes | scrub | source calls | source bytes | physical read bytes |
|---|---|---:|---:|---:|---:|---:|
| repetitive | Raw | 595,958 | 4.135 | 10 | 1,190,580 | 0 |
| repetitive | LZ4-fast | 427,325 | 3.823 | 10 | 853,300 | 0 |
| repetitive | Zstd-level1 | 406,618 | 3.894 | 10 | 811,883 | 0 |
| diverse | Raw | 1,016,512 | 5.854 | 18 | 2,031,686 | 0 |
| diverse | LZ4-fast | 830,207 | 5.919 | 18 | 1,659,059 | 0 |
| diverse | Zstd-level1 | 815,327 | 6.745 | 18 | 1,629,297 | 0 |

该smoke仅验证persistent-path harness、完整结果和逻辑I/O计账。它是单样本、共享虚拟块设备、未清理
host page cache，且`/proc/self/io`物理读取为零；因此不形成延迟分布，也不声称物理HDD性能提升。

## 未关闭发布门禁

- 在目标物理HDD记录型号、转速、CMR/SMR、文件系统和cache控制，运行至少100,000文档×30样本三codec；
- 分别执行cold、warm和前台读写混合，记录P50/P95/P99、设备队列、逻辑/物理bytes与维护干扰；
- 在原生x86-64和原生ARM64执行相同正确性/损坏矩阵及性能入口，验证canonical结果一致；
- 仅在QD 1/2/4对照证明收益且尾延迟、取消、内存、错误语义均达标后，才考虑替换默认positioned I/O；
- 24小时、7天及生产30天soak、真实断电/磁盘满仍属于全产品发布门禁。
