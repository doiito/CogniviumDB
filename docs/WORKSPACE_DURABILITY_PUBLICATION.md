# 工作区发布前的有界耐久合批

- 日期：2026-10-11；状态：B1显式存储SPI与Local接线已实现及验证
- 设计ee197cb6：[ADR-0476](adr/0476-workspace-durability-publication.md)
- 主实现39d58614；映射反例/设计3096f534，最终修复b3b5d7e8
- 共通依赖：[原账户有界屏障](GOVERNED_DURABILITY_BARRIER.md)

后续B2已由ADR-0477接入真实Retention冻结资源计划、Engine及CLI可选
策略，并通过新策略恢复/WAL/进程和相关L2，见[使用与验证](RETENTION_PUBLICATION_POLICY_VERIFICATION.md)。
本文B1历史验证范围保持，C默认/性能裁决尚未完成。

## 使用入口与资源合同

ArtifactStore新增object-safe的workspace_sync_memory_bytes与
publish_workspace_with_sync。未知store默认明确返回
ARTIFACT_WORKSPACE_SYNC_UNSUPPORTED，不调用producer、代付费用或静默
回退。原publish_workspace继续逐文件立即同步，maintenance行为保持。

```rust
let extra = store.workspace_sync_memory_bytes(producer.plan(), 4)?;
// Add extra to the frozen build peak and check the original operation cap.
let published = original_io_scope.run(|| {
    store.publish_workspace_with_sync(seed, producer, &original_build_memory, 4)
})?;
```

这是底层SPI调用模式。调用者须提供原构建父内存，把extra计入冻结峰值
及原operation上限，不能新建独立池或用store.load_memory代付。后续B2
已通过绑定发布对象落实该责任及Engine/服务可选配置；SDK请求不变，
默认仍未改变。最终打开峰值须与构建加费用取max，详见上方B2记录。

Local规划复用实际发布plan校验：scratch+final+Manifest总条目≤4096，
无scratch最多4095 final，原generation/file/workspace容量限制保持。
participants为1～8，含调用线程，实际并发不超过文件数。pending费用为
4096+1024×final_count，加共通barrier的真实线程/控制费用，全部checked。
在capacity/staging/emitter I/O之前一次预付，有限prepaid子账本由原预留
支持，barrier不重复扣父费。预付贯穿producer，B2不能只按同步阶段规划。
FD治理费用不是完整内核RSS证明；OS句柄限制及真实RSS仍须独立验证。

## 所有权、顺序与错误

PendingFinalSync独立模块预分配有限Vec<File>并检查capacity，不增长、
clone FD或为同步按路径重开。emit_owned在原flush/hash后移交实际写入
句柄；scratch与默认final保持旧策略。原命名/唯一性/长度/工作区计量/
语义readback保留。strict捕获原写observer/domain并继承原绝对期限，不
续期/补额/新建scope，不依赖TLS自动跨worker传播；无原写账本、只读/
封印/过期/domain错误或原父费不足在producer/发布I/O前拒绝。

顺序：producer/readback → output/ownership/usage校验 → 全部原FD的
joined sync_all → 释放FD/预留 → 原Manifest write+sync → 原目录sync/
no-replace rename/两父目录sync。Err/unwind不写Manifest或install，所有
sync先settle，工作区关闭FD/释放费用后外层staging才清理。内核阻塞同步
不能即时取消。私有readback不等于耐久或发布证明。

原额度耗尽/期限过期时清理也可能被拒绝，不偷换新scope。未发布私有
staging可在后续合法重新open时按原reconcile清理，原账本收据不变。
首backend为真实File::sync_all，保留FileSync故障点；私有审计backend
不作为公开跳过耐久接口。没有io_uring实现、默认并发或格式变更。

历史component_io_error重建IO_ERROR为ARTIFACT_IO会丢retryable。反例
实际证明TimedOut得到false；b3b5d7e8改为只转换code、保留message/
retryable。TimedOut/WouldBlock/WriteZero保留true，PermissionDenied仍
false，其他稳定码/原账户错误保持。此修复不等于旧期限根因关闭。

## 实际验证、成本与证据

39d58614一次完整模块L2：API49、本地制品188通过/7ignored，共237
（12新/225相关）；component/root strict、default、原ARM cross/架构/
正式文档/fmt通过。既有默认发布/进程故障/恢复用例不是新Engine策略矩阵。

新增映射反例确认旧行为失败后，最终b3b5d7e8仅定向18通过：12同步合同
及6默认workspace/seekable/stream/恢复/源错误消费者；strict/default/
原cross/static通过。未重复112秒清理循环、全Engine/SDK/26E2E/
production/workspace软件链。本轮去重238（13新/225相关），7ignored
不计：原237中17项被最终定向结果替换，再加新反例1；L1不重复加数。
最终Local inventory196不是最终程序执行196项，不拼成一次不存在的
最终完整链。源差异证明其他测试不变、生产补丁仅映射分支；gzip保存
原实际程序，不能以已覆盖同名target冒充旧程序。

新增覆盖未知adapter拒绝/规划/父费/原写账户拒绝零I/O、public opt-in
真实同步与默认Manifest/reopen一致；串行/配置4及8路（两个文件实际≤2
参与者）的原inode唯一、readback先行/Manifest不存在、父费不重复；
收据错误/producer错误或panic零同步、原stable错误/原注入保持；另一个
sync在途时Err/unwind必须等待后清理/释放，原cap不补额及重开清理，
晚完成计账但不成功。共通八文件/启动失败/并发上界复用0475证据。

worktree target/verification保留以下实际终态（时间为2026-10-11 UTC）：

- adr-0476-l1，handle38891，05:31:40 exit101：夹具缺Debug的E0277。
- adr-0476-l1-fixed，handle96678，05:33:01 exit101：7通过/1夹具失败；
  创建时已过期被正确拒绝，未到目标入口；不调整产品期限。
- adr-0476-l1-ready，handle81532，05:35:55 exit0：11+API1通过。
- adr-0476-l2，handle14872，05:41:05 exit0：237/7及检查通过。
- adr-0476-mapping-before，handle29983，05:43:58 exit101：原分类反例。
- adr-0476-mapping-after，handle21700，05:46:27 exit0：最终18项及检查。

postflight核对Cargo JSON、源码/runner/程序/gzip、逐case结果及差异。
最终JSON SHA256：eddedf2839e6ddc3699a7449f0904e6b7db6d76ad70ce6482da876c6a0530aec。
最终Local程序SHA256：9c8057d5cfd8d3db5799b984feb6d1c52ff3897cc0c1bfa3a4168a418a79bf72。
原API/Local程序及反例SHA另见原/最终postflight.json，不重复执行取证。

首次模块build guard4.036秒，API harness0.00/Local112.06秒；root strict
22.040/default17.039/cross27.040秒。补验build4.038秒，12合同harness
0.97秒；root strict18.039/default13.039/cross21.040秒。编译/guard与
实际harness分开，过滤清单/检查不计运行测试。

沿用Rust1.98.1/GCC14.2.0/原ARM链、jobs2/incremental0、持久ext4 TMPDIR
和8GiB保护；ext4功能测试不冒充物理HDD性能。运行期间冻结HEAD/源码/
docs/runner，确认handle终态才编辑。新增源文件≤3000行；不专门清盘/
上云，不改用户main .gitignore，未合主线/发布。

B2已由后续0477专项交付；C原30对、默认裁决、原生双架构/互换、物理HDD、真实
模型/质量/RSS/尾延迟/长稳/安全/fuzz及L3/N仍开放。原三项期限失败/
历史慢尾不关闭，不宣称端到端提速，execution_ready=false。
