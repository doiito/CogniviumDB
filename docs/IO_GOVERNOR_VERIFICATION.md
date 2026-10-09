# Positioned I/O Governor 首轮验证

本记录对应 ADR-0059～0065、0071～0074 的 Base/Run positioned source、顺序流 adapter、storage Manifest、WAL、recovery pack、backup copy、index artifact、Engine 根元数据、设备 identity registry、storage 发布、元数据生命周期、目录扫描内存与操作级容量清单接入。各 A/B 只量化其声明的局部路径，不代表全进程内存或所有组件 metadata 已经完成。

2026-10-09 ADR-0427补齐未入队及交付前过期的设备超时计量，原期限与
性能合同不变；177项受影响L1/L2通过、9项ignored，见[专项记录](ADMISSION_TIMEOUT_ACCOUNTING_VERIFICATION.md)。
该源码没有新性能报告，也不继承本页历史A/B为当前性能通过。

## 可复现输入

- 基准源码提交：`f09d1fe1eb523ca276bb9c79672e3fde44d68ed0`。
- 原始报告：[2026-09-10-io-governor-positioned-ab.json](performance-reports/2026-09-10-io-governor-positioned-ab.json)，SHA-256 `a435cb8f84eee6bf71134e73bbfd806475b3a7031c9f07155a570fb10e513dcd`。
- production profile，30 对交替样本；相同 64 MiB 文件、offset、buffer 尺寸和结果 probe。baseline 直接使用 positioned read；governed 使用生产 `FileByteSource`。
- 数据与报告位于 `/dev/sdd1` ext4 的 `/dev-data`，不是 `/tmp`。设备报告 Virtual Disk、`ROTA=1`，文件刚创建并同步，未清 OS cache；因此只能称持久虚拟工作盘上的热缓存分项。

## 首轮结果与裁决

| 请求序列 | baseline P50/P95 | governed P50/P95 | 配对均值变化与 95% 区间 | 裁决 |
|---|---:|---:|---:|---|
| 每样本 64×1 MiB 顺读 | 3.773/6.662 ms | 3.828/7.703 ms | +2.13%，-0.61%～+5.94% | 区间跨零，不证明回归或收益 |
| 每样本 512×32 KiB 随机页读 | 508.5/600.3 µs | 812.0/922.2 µs | +57.54%，+52.25%～+61.54% | 固定准入成本过高，必须优化 |

governed arm 完成 17,280 次、2,516,582,400 bytes，source 与 governor 计数完全一致；失败、取消和残留 in-flight 均为零。两臂合计 34,564 次进程 read syscall，`read_bytes=0` 说明样本主要命中 OS cache，不能推断物理盘读取。

首轮实现为了统一公平性，把无竞争请求也完整送入 ticket/有序 waiter/scheduler 路径。ADR-0059 已增加同锁内直接 admission 设计：仅当没有已登记 waiter 且容量足够时绕过队列结构，竞争路径和全部公平/硬限额语义保持不变。优化后必须用新的输出文件重跑，首轮原始报告不得覆盖。

## 同锁直接路径复测

- 优化源码：`b9481c0086b3474998989496acb228bb29601b52`。
- 原始报告：[2026-09-10-io-governor-positioned-fast-path.json](performance-reports/2026-09-10-io-governor-positioned-fast-path.json)，SHA-256 `8c29fe53822fbf0243e8a220b81c6c6e6aa3856c60d212c4d14bc3d83c776f66`。
- 1 MiB 顺读配对均值 -3.42%，95% 区间 -7.90%～-0.10%；不同运行窗口、热缓存和共享宿主下的小幅负值不能解释为设备提速。
- 32 KiB 随机页读 baseline/governed P50 为 500.2/656.7 µs、P95 为 665.6/757.9 µs；均值 +30.24%，95% 区间 +25.51%～+33.99%。相对首轮已有改善，但仍明确回归。

计数再次为 17,280 次、2,516,582,400 bytes 且零失败/取消/残留。裁决是不停在同锁优化：ADR-0059 继续冻结原子无竞争 capacity/metrics 与 queue-count 公平屏障设计，排队路径仍使用原 mutex scheduler。该实现完成前不把第二轮称为最终性能结果。

## 原子无竞争路径复测

- 优化源码：`4ee791ff0796bca843489fce4ea8c344fbab3476`。
- 原始报告：[2026-09-10-io-governor-positioned-atomic.json](performance-reports/2026-09-10-io-governor-positioned-atomic.json)，SHA-256 `199d70117baaf0625c348d603491c3abde3a83dc2a75485bf6ebb1c90f88dbb1`。
- 1 MiB 顺读 baseline/governed P50 为 4.011/4.027 ms；配对均值 +1.90%，95% 区间 -0.98%～+6.60%，仍不证明改善或明确回归。
- 32 KiB 随机页读 baseline/governed P50 为 503.3/588.8 µs，折合每请求中位增量约 167 ns；配对均值 +14.40%，95% 区间 +9.50%～+18.26%。相对最初 +57.54% 的固定回归约减少 75%，但低层热缓存分项仍未达到 ≤3% 门槛。

第三轮仍精确完成 17,280 次、2,516,582,400 bytes，`fenced=false` 且全部 queue/failure/cancel/in-flight 为零。原子 capacity/metrics 与 queue mutex 分离实现保留，因为它明显降低开销且不放宽公平和硬限额；这不是完整性能验收。下一裁决必须看生产点查、scan、checkpoint、recovery、backup 的 P95/P99 和混合维护债务，不能要求极短微基准的均值替代端到端门禁，也不能因本轮 P95 数字受离群点影响而宣称尾延迟改善。

## 未完成门禁

尚未覆盖队列深度 1/2/4、并发查询与维护、checkpoint/recovery/backup 完整路径、冷缓存、超缓存规模、真实机械 HDD 和原生 ARM64。即使优化后热缓存固定成本下降，也不能据此启用 io_uring、Direct I/O、改变 Raw 默认或声称 HDD SLA 已通过。

## WAL 顺序流与耐久屏障接入验证

- 实现提交：`41c69cd`。WAL Manifest/segment read、frame append、rotation digest、Manifest publish/rename、file/directory sync、tail truncate、retention 和 reclaim 使用共享 data/metadata admission；Engine 的打开、第二遍恢复、在线 verify、checkpoint 的 WAL 遍历及备份目标 WAL 验证注入同一实例。
- 13 个 resource-governor 测试通过；稳定准入错误穿过标准 `Read` 后仍恢复 `IO_ADMISSION_TIMEOUT` 与 `retryable=true`。WAL 31 passed/1 performance ignored，既有 frame byte oracle、最大帧、旧格式、错误/unwind/轮转/retention 矩阵保持通过。
- 新 WAL oracle 将 `max_request_bytes` 设为 16 bytes，追加 100-byte payload；完整 140-byte frame 的 completed bytes 精确一致，data 与 metadata admission 均增加，离开操作后 operation/byte in-flight 均为零。该测试证明分窗、分类和归还，不是性能收益证明。
- workspace all-feature tests 在持久工作盘临时目录执行；storage 80 passed/8 ignored、Engine 87 passed/1 ignored。HTTP 进程用例在受限沙箱因禁止 TCP listen 失败，同一测试在允许本机监听的环境重跑通过。

本批没有生成新的 WAL 性能报告。下一步必须先给 production WAL strict append/recovery 建立相同文件、相同 sync policy 的 raw/governed 30 对基准，再据结果决定是否优化 syscall 窗口；不得从功能测试推导 HDD 吞吐或尾延迟结论。

## Recovery pack 与显式 workload 分类

- 设计提交 `172843e`，实现提交 `69ed5f0`。共通 `GovernedWriter` 在真实底层 scalar/vectored write 处按 request cap admission，recovery pack 的 writer/reader/publication/reclaim 与 Engine 注入按 ADR-0061 落地。
- resource-governor 14 tests、recovery pack 9 tests 通过；原 pack raw/adaptive、CRC/digest、损坏、visitor、publication error/unwind 与 reclaim 用例保持通过。
- 16-byte cap pack oracle 包含 100-byte 普通记录与 5,000-byte dedicated 页。显式治理输出与兼容输出逐字节相同；maintenance publish 和 bulk visit 的 completed bytes 都精确等于 descriptor bytes，metadata 有独立计数，静止 in-flight operation/bytes 为零。
- Engine 资源用例确认 checkpoint 后 maintenance completed bytes 增加，带 pack 重开后 commit-recovery 有完成量，backup 后 bulk completed bytes 增加。该证据验证路由与计量，不证明设备性能。

本批未生成 production A/B；真实 HDD、受控冷缓存、混合并发和双架构性能门禁不变。

## Backup 双设备角色与复制计量

- 设计提交 `61a25c5`，实现提交 `01ef885`。不可变 `BackupIo` 聚合 source/destination governor 和 context；Engine 使用 shared bulk 实例，库调用方可传两个设备实例。
- backup-local 10 tests、Engine 87 tests（1 个性能测试忽略）、backup integrity 2 tests、独立进程 error/unwind/exit 2 tests 全部通过。原 source proof、target readback、Manifest old/new publication 与只读 verifier 语义保持不变。
- 16-byte request cap、两个独立 governor 的 oracle 中，16-byte 非空源使 source completed bytes=`16`、destination completed bytes=`32 + manifest_bytes`；独立 verifier completed bytes=`16 + manifest_bytes`。兼容与显式路径输出逐文件相同，三者静止 in-flight operation/bytes 均为零。
- 同一 governor 时，copy read、write、readback 是三个真实数据面方向，指标合计约为 payload 的三倍而不是逻辑备份大小。容量规划与告警必须使用分项 operation/bytes 和实际块设备指标，不能把软件完成量解释成物理介质写入量。

本批没有新的 production 报告；Engine 尚未自动发现 destination device，真实同盘/跨盘 HDD 性能和干扰门禁保持未完成。

## Index artifact 与同步作用域分类

- 设计提交 `a63b817`，实现提交 `f6fe8da`。`LocalArtifactStore` 复用 caller-owned governor，独立 `io.rs` 负责有界内容读写、file/directory sync、namespace mutation 和稳定错误映射；provider-neutral `ArtifactStore` SPI 与既有文件格式不变。
- fallback maintenance 与同步线程 `IoContext` scope 共同决定 class：Engine startup/reconcile/open 为 commit-recovery，在线 publish/quarantine/sweep 为 maintenance，backup export 为 bulk。scope 不保存 governor、不跨线程，正常返回与 unwind 均恢复。
- 16-byte request cap oracle 中，publish maintenance completed bytes 精确为 `15 + manifest_bytes`，open commit-recovery 精确为 `15 + manifest_bytes`，export bulk 精确为 `manifest_bytes`；数据分块且静止 in-flight operation/bytes 为零。export 不读取 payload，后续复制由 backup source governor 计量。
- resource-governor 14 tests、artifact 12 tests、Engine 87 tests（1 个性能项忽略）、备份/恢复进程用例与完整 HTTP E2E 通过。测试临时文件固定在 `/dev/sdd1` ext4，不在 `/tmp`；设备为 Virtual Disk/ROTA=1，因此这里只证明 byte identity、分类、限额与故障语义。

本批未生成 artifact production A/B。小文件多 generation、大 postings/vector/graph、1k generation 启动、query+rebuild、长期 sweep、真实 HDD 冷热缓存和原生 x86-64/ARM64 仍须独立报告；未达到门槛前不得据此启用 io_uring、Direct I/O、mmap 或改变压缩默认。

## Engine 根元数据与初始化续接

- 设计提交 `d928eec`，实现提交 `a542f9d`。`engine/initialization/io.rs` 收口数据根 mutation、LOCK create/truncate/write/sync、FORMAT/CURRENT 固定内容读取、exclusive temporary write、无覆盖 hard-link publication、清理和目录同步；所有内容按 request cap 分块。
- 读取同时验证命名路径与已打开文件的类型、长度、Unix inode identity、EOF 和精确字节。初始化只接受 empty、正确 CURRENT 前缀、完整 root 三种状态；错误字节、缺失 CURRENT 的 FORMAT、symlink 和非普通文件不修复、不覆盖。
- 8-byte cap 测试验证 data/metadata 多次 admission、稳定 LOCK 的 32 线程单 winner、正确前缀续接、admission timeout 不落盘及静止零 in-flight。Engine 根用例 7/7、全工作区库测试和完整 HTTP E2E 在 `/dev/sdd1` 持久临时路径通过。

本批未运行启动 production A/B，也未改变文件格式、CRC/压缩或 backend。普通 path metadata、集中重启、真实 HDD 冷热和原生 x86-64/ARM64 仍是后续硬门禁；多数据库同设备 registry 的后续实现与边界见下一节。

## Device identity registry 与备份自动分域

- 设计提交 `75e9697`，实现提交 `b764373`。foundation registry 按 bounded opaque identity 共享 governor，默认容量 64、硬上限 4,096；同 identity 的 policy 必须完全一致，snapshot 确定排序且在 runtime 生命周期内保留累计量。
- 公开 `DatabaseRuntime` 聚合 registry 与可注入 resolver。默认 Unix resolver 使用 `st_dev`；新根先按最近存在目录治理创建，再按实际根绑定。多库宿主显式复用 runtime，兼容单库 open 不使用隐式全局状态。
- backup 解析已存在输出父目录，同 identity 复用源域，异 identity 分离目标域；copy/write/readback/Manifest/目录屏障及目标 pack+WAL validation 都计入 destination。metrics 保留兼容 source snapshot，并新增逐 identity registry snapshot。
- registry 18 tests、runtime 3 tests、Engine 95 tests（1 个性能项忽略）、backup integrity 2 tests、backup 独立进程 2 tests及完整 HTTP E2E 在 `/dev/sdd1` 持久路径通过。同设备双库累计量可见，policy conflict 在目录/FORMAT/WAL 前失败；注入双设备 resolver 后两侧 bulk 独立增加且静止零 in-flight。

本批没有 production A/B。`st_dev` 不是物理 spindle 证明；同盘多库/跨盘备份、复杂 RAID/LVM、集中重启、混合负载、真实 HDD 和原生 x86-64/ARM64 仍必须实测，不能据此启用新的 I/O backend。

## Storage 发布耐久边界

- ADR-0071 将 Base/Run staging 的 target preflight、exclusive create、内容写入/回读、file sync、no-replace link、temporary unlink、directory sync，以及 storage Manifest 的 create/write/file sync/rename/directory sync 接入 caller-owned governor；测试便利入口也不保留 raw 分支。
- 启动 recovery seal 在 orphan reconcile 前，以 commit-recovery 记录 Manifest file sync 与目录 sync；history augmentation 和 range checkpoint 明确归入 maintenance。3-byte cap、准入占满后重试、错误/进程退出矩阵均要求无 permit 泄漏且不覆盖 authority。
- `/dev/sdd1` ext4 的 production 30 对 segment 发布 A/B 在 4 KiB 与 1 MiB 下保持相同进程调用和 physical write bytes；两个延迟差异区间均跨零。该设备是 WSL2 Virtual Disk，不是物理 HDD，完整原始样本和复现边界见 [Storage 发布验证](STORAGE_PUBLICATION_VERIFICATION.md)。

## Storage 元数据与生命周期边界

- ADR-0072 新增无业务名称知识的共通 `metadata_io`，治理 storage root/source/Manifest metadata、目录创建/枚举、capacity、generation 和 orphan/quarantine/reclaim。目录 open 单独准入，之后最多 64 entries 一个量子；generation 从重复扫描改为一次有界扫描。
- ADR-0073 让 capacity/metrics/generation 以同一 scanner 流式折叠，只有 startup/purge preflight 保留 charged collection；64-entry 临时量子与集合都派生自进程父内存预算，visitor 在 metadata permit 之外运行，避免单 operation 配额下嵌套自锁。
- 启动路径归入 commit-recovery，维护/容量/回收归入 maintenance，backup active Manifest 归入 bulk；单元测试要求 interactive 不增加、静止零 in-flight。purge 在错误时仍携带已成功删除的部分计数，不减少 rename/unlink 后 directory sync。
- `/dev/sdd1` ext4 production 30 对 warm scan 中，64/4,096 entries 的配对均值变化为 +1.53%/+0.85%，95% 区间均跨零；空目录有约 0.3 µs、+18.21% 的稳定固定成本。两臂进程调用一致、physical bytes 为零。该结果支持保留 64-entry quantum，但不是物理 HDD、cold-cache 或 ARM64 认证；完整样本见 [Storage 元数据验证](STORAGE_METADATA_VERIFICATION.md)。

## Storage 操作级容量清单

- ADR-0074 用一次 root+quarantine 流式 fold 同时取得容量与最大 generation；maintenance guard 内的 Base/Run/Manifest 后续准入只检查内存态清单，并在 hard-link 前以实际 encoded bytes 推进。清单不持久、不代替 namespace，失败后的下一操作重新扫描。
- 自动 freeze/compaction、multi-Base global checkpoint、history 与 range 测试硬断言 scan 按独立操作数增长；Engine 指标公开 scan/admission/reuse 饱和计数。
- `/dev/sdd1` ext4 production 30 对 warm A/B 中，4,096-entry × 16/128 的配对均值下降 91.73%/98.87%，software metadata operation 从 2,001,840/16,231,680 降为 124,890；physical read bytes 为零。结论只覆盖重复 metadata scan 的消除，不是物理 HDD cold-cache、混合负载或 ARM64 认证；完整样本见 [Storage 容量清单验证](STORAGE_CAPACITY_INVENTORY_VERIFICATION.md)。
