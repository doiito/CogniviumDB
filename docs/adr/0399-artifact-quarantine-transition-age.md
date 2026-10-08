# ADR-0399：隔离区年龄绑定真实转换而非制品创建时间

- 日期：2026-10-08
- 状态：先行设计后已实现c4de2038；443项专项及严格/交叉门禁通过，现按INTEGRATION_0400计划合入6135a7fd，新组合待验
- 前置：ADR-0008两阶段回收、ADR-0387共享代际控制；基线753e4742

实际反例、受测源码/产物与终态见[隔离年龄验证](../ARTIFACT_QUARANTINE_AGE_VERIFICATION.md)。

## 1. 已核实缺口与交付顺序

LocalArtifactStore::quarantine把generation rename到quarantine，不刷新目录mtime；
sweep_quarantine却以目录mtime判断独立grace。一个早已创建、刚刚隔离的合法制品因此
可能立即被物理删除。成员清理又会改变目录mtime，使中断重试的年龄不稳定。
uncertain publish路径同样rename旧目录，但其UUIDv7名称已包含本次转换时间。

先提交本设计；在真实publish→旧mtime→quarantine→grace sweep上证明旧代码失败；
再增加独立quarantine模块，统一普通/不确定转换的时间身份解释和安全选择，最后验证
原scope、只读、错误分类、资源与进程边界。主线753e4742完整软件链保持冻结，不改动。
本步纠正年龄，不把尚未治理的全量目录collect/递归purge或共享lease称为已完成。

## 2. 稳定身份与时间语义

普通隔离目录使用单一新名称：q-{index_blake3}-g-{generation:020}-{reason16}-t-{millis:020}。
转换时间由服务端在实际metadata permit内、rename前采样；它表示被准入的隔离转换开始，
不是制品创建时间，也不声称精确等于设备完成fsync的时刻。deadline/原I/O scope不刷新。
新名称不改变artifact Manifest、分页文件、Catalog WAL或公开DTO，不增加持久reader兼容层。

uncertain-{canonical UUIDv7}复用UUIDv7中已有服务端毫秒时间；不再回退目录mtime。
名称解析验证完整前缀、固定宽度、十六进制大小写、非零generation、规范UUIDv7及
checked时间转换。未来时间不会提前清理。墙钟倒退只能推迟grace；不承诺防管理员
更改机器时钟或恶意修改namespace，仍要求现有独占writer和受信文件系统。

旧普通名称和任何未识别名称没有可证明的转换年龄，继续计入scanned但不进入purge；
不得推断旧mtime等于隔离时间或随意删除未知目录。首次正式发布前采用这一新名称，
不为开发期旧目录增加兼容写路径；后续有界maintenance必须显式报告此类保留债务。
即使未知目录不选择删除，原根symlink/非目录检查仍失败关闭，不能借此绕过安全检查。

## 3. 模块化与算法

crates/index-artifact-local/src/quarantine.rs保存普通转换、uncertain转换、名称构建与
年龄解析；lib.rs的ArtifactStore分派到模块。错误分类、原无覆盖检查、原父目录sync
以及moved_bytes的既有含义保留。名称不出现在公开响应或日志中。

本步sweep按稳定年龄和原名字排序，grace/limit及purged_bytes合同不变；禁止以mtime
排序后再用新的年龄判断，避免选择顺序漂移。只读在任何I/O前拒绝。若年龄未知保留，
原ArtifactStore接口没有pending明细，不伪造清理成功或扩大现有报告字段。

后续必须另行设计并实现O(limit)候选选择、有界总检查数、父内存预准入、逐成员
metadata与有界树后序删除（保留原合法嵌套树语义）、部分清理重试/真实进程矩阵。
共享读pin/原子reclaim claim仍按ADR-0387在共通artifact层贯通index/retention/backup，
不能以年龄修复或文件handle可读替代lease证明；备份全程commit guard不移除。

## 4. 反例与验证门禁

1. 真实publish后用std::fs::FileTimes设置很旧的generation mtime；刚quarantine，再以
   now−3600秒清扫必须purged=0，释放全部内存；旧代码必须确定性purged=1而失败。
2. 到达新转换年龄的清扫仍删除；改动目录mtime不得改变选择；同年龄按名字稳定排序。
3. uncertain UUIDv7年龄可读；旧名称、非规范时间/UUID、未知/非UTF-8目录保留，不猜测；
   根symlink/非目录、只读、未来cutoff、空/过大limit保留原拒绝。
4. metadata quota/deadline覆盖实际rename及父sync，不确定转换仍只处理其精确final path；
   原发布故障、staging/Drop和真实Engine reclaim/reopen/backup回归不变。
5. 独立持久ext4、原Rust1.98.1/GCC14.2.0/ARM64 musl链和target；fmt/3000行/正式文档、
   严格Clippy、组件及Engine专项、交叉后记录实际源码/产物和原失败。完整新组合另验。

年龄功能不是HDD性能或设备断电证明，原生双架构、安全、真实模型/质量/RSS/P99、
配对性能和24h/7d/30d长稳仍开放；完整production-complete保持execution_ready=false。

## 5. 实施前反例与无覆盖细化

真实反例已在547e2a83加新增测试上确定性失败：刚隔离的旧mtime制品purged=1而预期0，
2026-10-08 00:51:46 UTC退出101。target/verification/adr-0399/negative.7HKmuNyd保留
受测HEAD、tracked patch、新测试归档与SHA、命令/日志和终态；不是编译失败或测试零执行。

转换复用现有io::rename_no_replace的rustix NOREPLACE算法，新增可在实际metadata
permit内构造目标的共通入口；原固定目标入口也复用同一个原始rename helper，避免复制
算法或exists→rename竞争覆盖。普通目标冲突仍为QUARANTINE_EXISTS，uncertain失败
保留原final path与原发布错误。时间错误仍为ARTIFACT_TIME，不以I/O错误掩盖。
名字parse只读取ASCII固定身份，不解析Manifest或hash全部文件；非规范名仅保留。
