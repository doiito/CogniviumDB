# WAL 故障原子性与磁盘成本验证

状态：ADR-0054 实现及定向测试已落地；最终全量门禁与性能报告单独记录，不等于整个产品生产认证。

## 实现边界

共通 sticky I/O attempt、流式摘要和完整 vectored write 与 provider 分离；WAL 拆为配置/模型、帧、文件、Manifest、扫描恢复、追加、轮转和故障适配，单文件保持数百行。Engine 六个实际 append 位置统一准入，WAL health 不依赖被隔离/中毒的 mutex；FORMAT 最后发布，LOCK 为保留 inode 的内核锁。旧 PID 锁版本须停止后离线升级，不认证混合进程运行。

frame v1/Manifest v1 不变，IEEE CRC 共通 auto/portable/hardware、列式 Raw/adaptive 与过滤 Off/On 保持原边界。本轮不启用 io_uring/Direct I/O、不改变默认 Raw/Off、不用 CRC32C 替代 IEEE。sealed 恢复同时做 CRC/流式 BLAKE3，去掉全段临时副本及重复读取；返回全部历史 payload 的 Engine 恢复接口仍占内存，未完成全进程 governor。

## 故障与功能证据

- WAL：10 追加、13 轮转、9 初始化、7 恢复位置，各 Error/unwind，共 78 个组合；另含 sync 隔离。所有实例失败后拒绝追加/sync/维护且文件不变；旧 health 句柄不会被重开解封。
- 恢复/格式：18 种非法 Manifest、实际帧数/连续序号、缺失目录/Manifest/current/sealed、非法路径、损坏 CRC/marker/flags、各字节不完整尾部、容量/计数拒绝与只读校验不改文件。新默认 vectored 与故障分片编码逐字节一致，短读/短写/Interrupted 有独立 oracle。
- Engine：六类入口 × 四个追加位置，验证旧业务 head/权威读取、后续 WAL 和维护拒绝，以及重开原键的首次成功/幂等重放；轮转失败单列验证上一提交成功与下一 key 未占用。
- 进程：39 个 exit(86) 位置，轮转另跑 13 个模拟旧 Manifest 分支；12 组真实 HTTP 在 Raw/adaptive、Off/On、部分/完整帧之间验证 503 非重试、ready/live、旧资源可读和重开幂等。32 线程只允许一个锁持有者；独立进程持锁时修改 PID 诊断不绕过锁，强杀后重新获取。
- feature：默认 dependency graph 不启用注入，两个 probe 必须显式 feature，独立 target 不混入部署制品；两个原生 quality 和双向多段 WAL/v5 backup 是最终提交硬门禁。

初始本地定向 WAL 14 项、Engine `wal_` 过滤 13 项及独立进程 3 项已通过；后续增加了 payload 序号、帧/Manifest 编码容量和真实压缩/过滤 Base 夹具。过滤测试含以前已有项目，不能相加当作新增独立测试数。第一次沙箱 HTTP 监听被拒绝，获准后的相同命令通过。全量结果和原始 30 样本报告待完成后补录。

## 性能协议与未完成项

以默认 feature 的实际 WAL library 运行 production-profile integration test；128 B/4 KiB/64 KiB 每样本 16 次 strict append，与三次写+一次 sync_data 的同字节基线交替顺序。另对单个 64 KiB/1 MiB sealed frame 测轮转+4 KiB 新帧、恢复同步 open 和只读 verify；后两者耐久契约不同，不把差值称作算法提速。每组 30 样本、正确性检查在计时外，保存源码 SHA、原始分位数、配对区间、进程 I/O 和介质信息。

目录位于持久介质，但 OS cache 经创建/验证预热；Virtual Disk/ROTA=1 不证明物理 HDD。测试 harness 为 unwind，部署 binary 为 abort。未验证真实断电、ENOSPC/延迟写回、冷 HDD、并发维护 P99、设备级 QoS、WAL 保留/回收、全进程内存或长期混合负载。这些仍是独立未完成门禁。

兼容 v1 envelope 的 CRC 只覆盖 payload，长度字段没有独立 header CRC；长度位损坏若表现为物理不完整尾部，不能仅凭 v1 字节区分它与未完成追加。本轮没有给 v1 增添不存在的检测能力；带校验头的新帧格式、明确兼容策略与设备故障模型需要后续独立设计和门禁。
