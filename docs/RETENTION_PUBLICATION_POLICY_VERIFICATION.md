# Retention可选耐久策略：使用与验证

- 日期：2026-10-11；状态：B2实现及相关L1/L2通过，默认/性能裁决仍待C
- 先行设计379ba7b6：[ADR-0477](adr/0477-retention-bound-publication-policy.md)
- 受测实现977235e6；依赖[Local发布SPI](WORKSPACE_DURABILITY_PUBLICATION.md)

## 使用及边界

嵌入式配置`DatabaseConfig.retention_runtime.build_sync_participants`默认为
None，保持逐文件立即同步；Some(1..=8)显式选择最终文件合批同步，参与数
含调用线程。共享StorageTuning接受`--retention-build-sync-participants 4`
或环境变量`COGNIVIUM_RETENTION_BUILD_SYNC_PARTICIPANTS=4`，适用于serve、
verify、backup。遗漏不启用；0、9、溢出或非整数拒绝，不静默回退。

这是本地执行配置，不是HTTP/SDK请求参数；不改变持久格式、请求摘要、
幂等key、Catalog内容、Ready条件或默认并发。verify/backup配置解析不
表示主动构建。重启切回Immediate仍能确认原同key的唯一Ready结果。
CLI全模块实际验证解析/边界和三命令env绑定，不算新策略HTTP/全SDK/
服务配置E2E；新策略进程矩阵使用真实嵌入式API。

runtime新增`RetentionPublicationPolicy`及非Clone的
`PreparedRetentionPublication<'store>`。`prepared.bind_publication(store, policy)`
消耗原准备对象并借用具体store，执行及interrupted recovery不能替换
store。原prepare_build及PreparedRetentionBuild::publish_and_open保持旧API。
Engine在prepare绑定db.artifact_store及配置，publish/recovery消费冻结对象。

Batched增强峰值精确为max(原algorithm构建峰值+store完整同步费用，原
含final-open的操作峰值)。独立只读plan不篡改provider原计划，checked
运算及原limits/原父预算预检。费用由绑定store SPI规划，零/不支持/
非法拒绝；执行/恢复前复核，漂移拒绝在source重放/发布/隔离动作之前。
Immediate不查询新SPI、不附加费用，原plan语义保持。

费用覆盖producer全生存期，传原内存父身份；无第二池、load_memory
代付、续期、补额或自动重试。Local仍要求原写I/O scope、原绝对期限及
累计字节/metadata帽。全部原FD joined sync在Manifest之前；最终range-open、
四表/proof/source校验成功才生成VerifiedRetentionBuild，再由原WAL提交Ready。
内核阻塞同步不能即时取消；不宣称治理费用是完整RSS上界。

## 实际验证及复用

L2为一次冻结977235e6的默认并发相关模块：runtime全模块16、paged
factory::build_tests 26、Engine build::tests 27、retention_runtime::tests 27、
CLI全模块26，共122通过/2ignored。再复用本单元L1中源码未变的两项新
合批矩阵合同，共124不同通过（14新/110相关）；L1重复、inventory、
编译884和内部场景不加数。两ignored为私有child入口和production CPU
bench，不算直接通过或性能验收；不是完整Retention组合或完整产品L3。

新策略覆盖空/非空/外排四表与1/4/8配置、八真实final文件、原父账户、
精确增强峰值、默认不查新SPI、未知/零/溢出费用、原有效限额拒绝、
准备/执行父费竞争、缺写scope、发布/恢复费用漂移、Ready重开切策略、
发布后未Ready恢复、历史目标跨业务提交/checkpoint及四类原请求帽。
账本验证获批≥实际完成、完成字节分类和原帽；EOF/短读可能获批但未
读取，不能误要求获批字节与实际完成相等。

新策略实际20场WAL（10 append点×Error/Panic）及33场独立进程（10
append+final-open×Exit/TERM/KILL）通过；原默认同尺寸20/33也在本L2
完整执行。逐场复核原PID/status、恢复head2/3、最终head3、目标1、同key
重放和完整制品，内部场景不另加到124。共通Err/unwind等待/FD唯一/
spawn失败及源错误合同复用未变0475/76，不重复112秒清理循环。

新矩阵L1后仅改测试owner释放、新增限额/历史目标及设计状态。离线审计
确认旧source快照只有这三个测试文件及ADR不同，全部生产source/两矩阵
不变；保存原Cargo JSON/实际程序gzip，不以当前同名target冒充原程序。
最终strict源码与L2一致，仅ADR状态更新；组件/根all-feature严格检查、
default、原ARM cross、architecture/formal-docs/fmt均通过。

## 失败、终态及成本

证据位于worktree的target/verification，UTC终态均保留：

- adr-0477-paged-l1，handle86419，06:01:58 exit101：3通过/2 oracle失败。
  EOF获批与完成误要求相等；原构建峰值小于final-open，夹具在bind前拒绝。
- adr-0477-corrected-l1，handle79049，06:10:27 exit0：仅重测两失败，
  再续Engine新策略五合同（含两完整矩阵）及CLI两项。
- adr-0477-extra-l1，handle9214，06:11:52 exit101：Clippy发现测试
  对无Drop适配器显式drop；尚未执行新增两合同。
- adr-0477-extra-l1-fixed，handle81147，06:13:46 exit0：仅删该drop，
  组件strict、新增两合同及root strict通过，不重复新矩阵。
- adr-0477-l2，handle97737，06:17:20 exit0：122/2及全部计划检查通过。

未调整产品deadline/cap/默认并发/原矩阵样本。修正明确计算final-open
峰值，用有效原default限额及合法高费用SPI反例验证bind拒绝，不扩大
原限制。L2原5秒post-storage及10秒persistent合同成功，不代表旧完整
混合并发失败关闭；第三项catch-up矩阵原30秒失败本轮未重测。

L2主链149秒含编译、归档及检查；runtime/paged/Engine build/Engine runtime/
CLI harness分别0.00/30.79/52.39/5.17/0.03秒。新WAL24.96/进程42.27秒
在L1一次执行；首次root编译guard71.051/CLI45.044，新增两测试后root
46.044秒；L2热缓存runtime/Engine/CLI build约1秒、paged4.037秒。
组件strict2.036/root strict18.041/default15.039/cross17.042秒单列，不
将编译、等待、harness合并为性能比较或总开发测试占比。

postflight核验逐case去重、两矩阵完整集合、source/runnerSHA、Cargo实际
程序与gzip一致、旧源码复用边界及用户main .gitignore未变。
JSON SHA256：548914d0fc66c38659f9a405e2b1c8fb4b607bcbb4fcfa7e04ed2f83a91e087b。
最终Engine：4d4fbf0e18d966ebc91492f142522f034d06d636c0051384214b043fa36f3ad3。

## 仍开放

C本机三类原30配对后续已由[0478测量](RETENTION_PUBLICATION_PAIRED_VERIFICATION.md)
完整执行，但外排数值拒绝；默认裁决、真实HDD/RSS/尾延迟、双原生/制品互换、模型质量、
长稳/安全/fuzz及全L3/N未完成。持久ext4不等于已认证物理HDD，原ARM
cross不等于ARM64原生执行。旧三项期限失败/历史慢尾保持开放，不宣称
端到端提速或生产认证。原Rust1.98.1/GCC14.2.0/ARM链、jobs2/
incremental0、持久TMPDIR/8GiB保护、每源文件≤3000保持。未专门清盘、
上云、合主线或发布，未改用户main .gitignore，execution_ready=false。
