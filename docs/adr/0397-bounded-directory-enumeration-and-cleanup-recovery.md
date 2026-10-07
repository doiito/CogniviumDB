# ADR-0397：有界目录枚举与额度耗尽后的清理恢复

- 日期：2026-10-07
- 状态：先行设计后已实现9f2e64ea；323项专项与严格/交叉门禁通过；按INTEGRATION_0399计划合入，新完整组合待验
- 前置：ADR-0395同步I/O作用域；ADR-0396源工作准入

验收见[有界目录与耗尽清理验证](../BOUNDED_DIRECTORY_RECOVERY_VERIFICATION.md)。
本次证明同步预算/期限耗尽后的独立清理重试；后续ADR-0398已替换递归删除并独立验证真实进程终止恢复，不回写本次成绩；真实设备断电仍须另验。

## 1. 实际缺口与目标

artifact staging的reconcile_candidates及validate_candidate在检查上限前，使用read_dir
全量collect。目录项可先占用无界内存，一次metadata准入也会掩盖任意长的枚举。
external-sort已有64项分块和完整校验/删除两遍，但自有枚举实现不提供可复用的内存所有权
合同。构建I/O额度耗尽时Drop清理可能被拒绝，必须在新预算中安全重试，不能绕过原账本。

本步统一枚举基础设施、修复staging准入顺序并测试真实构建耗尽后的恢复。不将staging
清理当作已发布Ready前孤儿恢复，不删除generations中的正式制品，不扩大公开生命周期。
主线8a7559d4仍冻结验收；本步只在开发分支实施。

## 2. 共通枚举能力

在resource-governor增加独立directory_io模块，不让domain依赖另一个domain的私有工具。
GovernedDirectory持有ReadDir、原设备句柄、IoContext、父SharedMemoryBudget及非Clone
内存收费。打开前检查非空路径及4096字节上限并预留句柄工作区，再治理read_dir。

每次next_batch至多读取64个entry；每个名字不超过255个编码字节，保留OsString原始
名字及不跟随符号链接的file_type，不在共通层猜测namespace。每批在读取前预留最大
Vec/名字工作区，并以一次metadata_result_operation执行；回调不在设备permit中执行。
批量单位不是精确系统调用数，但任意长扫描必须持续申请额度，原scope deadline自然生效。
EOF不重复收费；若I/O/准入失败，游标封闭，不能跳过可能已消费的部分批次继续冒充完整扫描。

DirectoryBatch拥有不可脱离的MemoryReservation，只暴露借用slice，不能把Vec移出后
提前退费。调用者保存多批会累计父池收费。句柄与批次可独立释放，错误/panic也由RAII退费。
工作区包括有界路径、名字与句柄固定开销，是分配所有权估算，不宣称等于allocator RSS。
暴露确定的收费常量供规划/测试使用；共通层不承担目录写锁或不可信并发文件系统沙箱。

## 3. 两个实际消费者

### 3.1 Artifact staging

复用已有ArtifactLoadMemory实际父账本，不另起无限根或抬高默认cap。根和成员均逐批枚举。
在initialize_staging任何枚举前一次预留可计算的工作峰值：UUID身份数组、最多两层句柄/
批次及固定路径工作区；用已有prepaid账本分配内部所有权，不重复收费。增加独立的
reconcile admission计数，不把启动扫描归到manifest/payload读取，也不漏计拒绝。
只保留最多4096个规范UUIDv7候选，以固定16字节身份取代所有完整PathBuf；身份Vec在
分配前收费，超过上限立即拒绝。成员计数先checked增加再验证，超过原MAX_ARTIFACT_FILES+1
即拒绝；单批有界预取不得解释成已通过整个目录。总字节/普通文件/符号链接/嵌套目录及
未知名字的原规则不变。完成全部候选校验后，按UUID排序重建明确路径并删除、sync父目录。

迁移marker同样使用共通枚举验证空目录。legacy扫描忽略正式代际的语义保持，但枚举每批
仍消耗额度；不为忽略项积累PathBuf。只读open不执行清理。跨进程writer锁与独占namespace
仍由数据库owner保证，不因复用枚举器允许对活跃构建并行reconcile。

新增启动工作区可能拒绝不足的显式父池，这是应有的准入。原有仅测试只读manifest/payload
加载的极小内存夹具改为已有read-only opener，保持原读取上限和拒绝断言；另加低内存
writable-open拒绝且零删除的测试。不得提高生产默认上限来隐藏失败。
发布末次readback的低内存夹具不能改成只读：先在足够完成startup的父池打开，再持有
压力reservation，使publication阶段的实际可用额度仍严格等于原VERIFY工作区减1；
断言发布拒绝、无最终代际和owner释放，最后退还压力。它验证的是阶段压力，不是放宽门槛。

### 3.2 External Sort

用同一GovernedDirectory替换私有read_chunk/EntryInfo；保留名称/owner校验、先校验再
删除两遍与原故障点。原512 KiB reconcile预留转为已有prepaid子账本，两层目录/批次
从中收费，不能重复扣父池或放大既有峰值。相对路径只在处理一个entry时重建，使用同一
根、同一设备和原ScratchRoot独占许可；域错误继续保留原稳定分类。

## 4. 恢复与测试门禁

1. 共通单元/真实目录测试：0/1/64/65/多批、原始非UTF-8名、类型/符号链接、路径拒绝、
   不足内存先于I/O、返回批次独立持有收费、EOF、期限/metadata额度耗尽、错误后封闭及释放。
2. staging保留全部原测试；增加多批/超限/低内存/未知或符号链接零删除，并用真实scope
   证明未完成全量校验时metadata限额拒绝不会删除已验证的前部候选。
3. External Sort完整单元、codec、故障和进程恢复；prepaid父峰值不增加，所有权/独占
   拒绝不变，真实scope耗尽和后续reconcile分别记账。
4. 真实Retention工厂按有限metadata预算注入不同阶段拒绝。错误时无Verified候选，
   原收据不超限；若留下自身staging/sort namespace，新独立有界作用域在构建owner结束后
   才恢复。恢复不修改原收据、不删除已发布制品/未知目录，也不以存在性证明Ready。
   若重新耗尽可保留剩余债务再重试；不声称失败后一定零磁盘残留。
5. 持久ext4、独占target、8 GiB安全线、原Rust/GCC/ARM64链执行专项、严格Clippy/交叉、
   fmt/架构/正式文档。记录实际源码/产物及原失败；不与编译并行性能采样，不以交叉替代
   原生ARM64，不以Virtual Disk替代物理HDD。

本步之后仍须补公开控制面的强制预算接线、Ready前发布恢复、共享代际lease和Catalog
历史父预算。全产品production-complete保持execution_ready=false。
