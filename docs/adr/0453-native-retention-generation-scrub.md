# ADR-0453：原生Retention代际显式完整scrub

- 日期：2026-10-10
- 状态：已实现，原生专项通过；相关L2两项失败未关闭；execution_ready=false
- 验证：[原生scrub记录](../RETENTION_GENERATION_SCRUB_VERIFICATION.md)
- 前置：0387完整生命周期、0437共享准入、0438公开Ready、0445原生切换

## 目标与范围

增加公开嵌入式scrub_retention_generation，交付真正读取当前制品字节的显式
FullArtifact检查；不能把health或已有verified-prefix当磁盘健康证明。固定
generation只读诊断，不自动激活/回滚/追平/回收，不写WAL/幂等/audit/outbox。
本单元交付原生能力；HTTP、五SDK/MCP接线随后实施，完整生命周期仍为Partial。

结果scope固定base_artifact：包括Manifest强绑定、全部声明文件强摘要、分页
结构/codec/CRC与关系完整性，复用工厂FullArtifact路径。它不是当前Active
overlay/全部authority历史/备份/全库健康证书；不重放无关历史，不伪造当前head
或authority_verified。Catalog已有发布证明与source binding仍权威；scrub本身
不另行宣称重新证明业务语义来源。报告base_seq及开始时catalog_revision。

## 模块与接口

control-api新增inspection.rs：可复用RetentionInspectionLimits（deadline、
candidate、logical/device bytes、metadata五项有限上限）、RetentionScrubRequest
和固定尺寸RetentionScrubResponse/Scope；全部closed serde。默认30秒、1000万
candidate、128GiB逻辑/256GiB设备、100万metadata，与现有管理准备一致；期限
1..7天、其余非零，且不能扩大服务端原open配置。不增加依赖或持久格式版本。

Engine新增retention_control/inspection.rs共通只读准备会话，scrub.rs只做编排/
收据；沿用原shared run_engine I/O错误语义、factory registry、父内存、共享
每DB单昂贵permit及ArtifactStore真实代际读锁，不按provider名称分支，不复制
分页算法/CRC/压缩/hash/租约实现。源文件保持3000行以内，engine.rs仅薄导出。

原生方法参数tenant、generation、request、可信RetentionManageScope与caller
Deadline；system scope必需，generation非零。原生scope不是认证凭据，HTTP
后续必须在body/I/O前真正鉴权retention.manage，不允许请求体注入subject。
只读模式允许scrub，不调用require_writable/try_lock_commit；不清除任何fence。
不提供幂等键，因为每次显式调用应重新验证实际字节，不能从原结果账本回放。

## 执行、所有权与失败

1. 静态身份/限制/原caller期限收紧；父账户预付最多三份64KiB config/metadata
   重叠及2KiB固定响应。state try-read冻结单代记录、head及catalog revision，
   不遍历/复制历史；只允许有完整binding的Ready/Active/Retired。
2. 获取原非排队昂贵permit并释放state锁。以原父账户/同一期限建立device
   observer；request只收紧原硬配置，不重置阶段预算或deadline。
3. 预付目标candidate，full scrub必须至少读取声明total_bytes；逻辑/设备字节
   cap连该下界也不满足时在Artifact I/O前拒绝。由registry准备并打开全新隔离
   instance；不从当前runtime/cached prefix直接成功，完整调用FullArtifact。
4. provider保持真实generation读pin直到最后复核；Manifest/config/descriptor/
   base/source binding与原Catalog发布证明匹配，完整报告必须is_publishable。
5. state再try-read，目标完整record不变才返回；目标fail/切换/回收等漂移冲突。
   无关业务commit或其他代际变化不要求重扫。结果明确为开始时的单代观察，不
   冒充最终global revision；失败无partial success/隐式重试或后台修复。
6. 返回收据只拥有父费用与固定报告，不泄漏可安装candidate/proof或原文/path/
   config/凭据；provider/读pin/permit/准备费用及时释放，响应owner存活期间
   保留对应费用。不持state/commit锁做I/O、hash或大对象析构。

响应包括实际checked artifacts/dependencies/pages/bytes、消耗candidate/logical
bytes及device已完成读/写/metadata计数，写字节应为零；这些是原governor观察，
不是物理HDD吞吐、RSS或OS全syscall零写认证。错误/到期/unwind释放本次费用、
pin与permit，不安装临时实例，不改变旧runtime、Catalog或durable head。

## 验证与失效范围

新API此前不存在，不把缺类型编译失败包装成行为反例。L1新DTO严格JSON/default/
MAX/重复/未知/零/期限边界；真实公开Ready/Active/Retired/空代际、每次真实读、
原头/审计/runtime不变、响应父费；真实文件篡改后health仍只观察但scrub拒绝；
权限/目标/Building/Failed/缺失/过期/超硬配置/不足声明字节在I/O前拒绝；
共享permit/state忙、内存耗尽/设备预算失败/unwind释放；pin与独占claim竞争、
准备后目标变动拒绝而无关业务提交允许、只读重开不写数据。

L2一次control-api完整合同与Engine retention_control（新scrub、原读/写/build/
switch）默认并发、runtime原消费者、相关artifact/paged factory/open合同；
root strict/default及原ARM64 cross/格式/架构/正式文档。只有Engine/DTO新增，
既有HTTP/SDK/MCP路由/wire未接线且实现未改，其组件证据不失效；当前新Engine
必须通过真实旧HTTP管理直接消费者，不能仅靠能够编译。冻结后执行，不在
每个中间小编辑重复整链。记录源码/程序/输入、编译/执行wall及失败原件。

稳定生命周期批次仍需完整L3/production和N。新scrub正常路径read-only，不为
它伪造耐久切点；已有WAL提交fault/process合同在其原消费者L2中保留。HTTP/
全SDK/MCP显式scrub及其E2E另升级，完整catch-up/reclaim、历史慢尾预检、原生
x86-64/ARM64/互换、物理HDD、30对/质量/RSS/P99、安全/fuzz/长稳仍开放。
固定Rust1.98.1/GCC14.2.0/原musl链、jobs2/incremental0/8GiB保护与持久TMPDIR。

## 首轮L1反馈与局部补验

9ec92ba2首轮DTO4通过、原生16中15通过1失败，失败原件保留于
target/verification/adr-0453.l1.DvtqvSmq。失败断言错误地要求响应owner存活时
总retained父费回到基线；实际多出的2048字节正是设计要求保留的响应费用。
仅修正测试：存活时基线+2048，drop后子/父账户均回到基线，不改生产预算。
同时补验真实data尾字节损坏（不只header）、修复原字节后重新成功，以及通过
原WAL Catalog事件构造Reclaimed后零Artifact I/O拒绝。该夹具不是公开回收
功能交付。终态后精确复测三项受影响测试，收敛后一次L2，旧失败不得删除。
