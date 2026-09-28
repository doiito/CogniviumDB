# ADR 0322：Format 1.3 六文件备份恢复门禁

- 状态：Accepted
- 日期：2026-09-28
- 依赖：ADR-0320、ADR-0321、ADR-0241

## 背景

Format 1.3 external producer、发布后重开和查询已经贯通，但首次正式激活还要求证明完整数据库备份能够携带其六文件
代际，并在新数据根恢复后重新执行相同的Provider打开和FullArtifact证明。只复制六个payload或只验证Backup Manifest
摘要都不足以证明Catalog绑定、代际Manifest、水位、registry以及跨文件语义能够恢复。

备份实现已经按`IndexCatalog::visit_bound_artifacts`枚举所有未回收且带artifact绑定的代际，再通过
`LocalArtifactStore::export_view`导出代际Manifest和全部payload；该机制不应增加format 1.3文件名白名单。

## 决策

1. 继续以Catalog绑定作为备份成员权威。Format 1.3不得在Engine备份层增加六个文件名分支，也不得绕过通用
   `ArtifactStore`导出合同。
2. 门禁必须从正式Provider external build开始，激活由其生成的1.3代际，确认Artifact Manifest恰好绑定六个payload，
   然后执行完整数据库backup。
3. 在独立持久目录直接打开备份，启动路径必须从Catalog找到1.3代际，经range source执行header-only规划、
   FullArtifact scrub、模型与reader重开，并恢复为活动查询对象；禁止重建代替恢复证明。
4. 恢复后必须验证descriptor格式、generation、水位、六文件FullArtifact报告及真实查询结果。备份中任一1.3文件被修改，
   只读恢复必须失败关闭且不得修改证据。
5. `preferred_format`切换仍由ADR-0320控制。门禁测试可以通过仅测试可见的格式注入缝复用完整生产构建函数；该缝不得
   进入HTTP/SDK或生产请求模型，避免形成预发布多格式写入API。

## 资源与介质

测试源、数据库和备份目录必须位于仓库所在持久文件系统，不使用`/tmp`或`/dev/shm`。构建沿用external plan的内存、
scratch、final和设备容量准入；备份沿用源/目标设备I/O governor、目标容量账本、逐文件摘要回读和原子Manifest发布。
功能E2E不冒充物理HDD性能或原生ARM64互换证据。

## 验收

- active 1.3代际的Artifact Manifest为六个payload，备份同时包含该Manifest和六个payload；
- 原数据根重启与独立备份恢复均保持活动generation和查询结果，`Database::verify`报告六文件FullArtifact；
- 备份payload单字节损坏导致只读启动失败；
- 完整测试、严格Clippy、x86-64/ARM64编译、架构和正式文档门禁通过。
