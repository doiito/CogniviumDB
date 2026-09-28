# Format 1.3 六文件备份恢复验证

日期：2026-09-28
设计：[ADR-0322](adr/0322-format-1-3-backup-restore-gate.md)

## 已验证边界

- 在仓库所在持久文件系统创建源数据库与独立备份目录，不使用`/tmp`或`/dev/shm`；
- 通过与生产入口相同的Provider external build生成并激活format 1.3代际，Catalog绑定的Artifact Manifest恰好包含
  partition model、quantization model、FP32 data、quantized data、Point Route和Partition Directory六个payload；
- Engine备份不识别上述文件名，而是通过Catalog和`ArtifactStore`权威枚举导出一个代际Manifest及全部六个payload；
- 独立备份目录启动后保持format 1.3、generation 2和活动状态，启动期完成FullArtifact scrub、模型/reader重开，
  检索结果命中原Claim；
- 源库和恢复库的`Database::verify`都报告`checked_files=6`、`checked_entries=1`；
- 备份中的quantization model末字节翻转后，只读启动失败，失败前后损坏文件逐字节不变，未发生隔离、重建或修复写入。

## 接口边界

生产`IndexBuildRequest`仍由Provider选择唯一默认格式，没有暴露开发期format参数。测试使用仅在`cfg(test)`下可见的
格式注入入口，并复用完整的生产构建、Catalog提交、激活、备份与启动恢复函数。该入口只为默认切换前验证1.3，
不构成多格式写入兼容承诺。

## 未关闭门禁

本结果是持久文件系统功能E2E，不是物理HDD性能或原生ARM64证据。format 1.3系统化Error/panic/进程退出软件矩阵已由
ADR-0324关闭；原生x86-64/ARM64互产互读、百万级RSS和物理HDD cold/warm/mixed测试仍需完成；`preferred_format`
保持1.2，直到ADR-0320全部激活门禁一次性关闭。
