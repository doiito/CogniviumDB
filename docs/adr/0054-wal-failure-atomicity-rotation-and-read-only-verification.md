# ADR 0054：WAL 写入不确定性、轮转原子性与只读校验

- 状态：Accepted；设计先于实现，不代表整个生产矩阵完成
- 日期：2026-09-10
- 前置：ADR-0001/0003/0031/0038/0047/0048/0053、完整需求矩阵

## 证据与目标

当前 WAL 在 header/payload/marker 分步写入或 sync_data 失败后不记录不可恢复状态，部分 Engine 入口直接返回错误后仍 ready；下一笔可在坏尾部继续追加。轮转在发布前修改活动 Manifest/file，且发生于当前业务帧已同步之后，轮转失败会把已持久化业务报告为失败。open 自动创建 Manifest/current，不能区分丢失文件与空库；verify 调用 open，会创建文件和截断尾部；sealed 校验与轮转全量读文件，增加 HDD I/O 与内存峰值。Manifest 尚缺 ID/序号覆盖/帧数/容量的完整交叉验证。

本轮统一 WAL admission→frame→sync→install、上一段轮转、初始化与重开、只读 WAL verifier 和 Engine 六类 append/健康/备份入口，保持 frame v1 与 Manifest v1 字节兼容。已存在的列式与索引持久格式不改动。

文件同步不替代目录同步，见 [fsync(2)](https://man7.org/linux/man-pages/man2/fsync.2.html)；rename 的原子可见性不证明持久性，见 [rename(2)](https://man7.org/linux/man-pages/man2/rename.2.html)。[Rust File::try_clone](https://doc.rust-lang.org/std/fs/struct.File.html#method.try_clone) 会共享文件位置，因此摘要/恢复使用有明确游标所有权的流，不能以复制句柄当作独立 offset。

## 模块与共通组件

| 模块 | 职责与边界 |
|---|---|
| common/recovery guard | 复用第一失败原子 fence，扩展数据写/数据同步/轮转读/新文件/恢复同步阶段；通用 I/O attempt 与既有严格三阶段 Manifest capability 分开，显式 complete，不在进程内 clear |
| common/stream I/O | 有界 BLAKE3 Read adapter/摘要、完整 vectored write；短读、短写、Interrupted、WriteZero、长度溢出及逐字节 oracle；不依赖 WAL/存储 provider |
| testkit/fault control | 泛型每实例、指定第 N 次事件、一次性 Error/unwind/exit 控制；storage-local 与 WAL 的事件 enum/错误映射各自拥有，默认部署不接入控制器 |
| wal/config + model | 容量/段目标、版本、Manifest/descriptor/inspection/health；稳定 v1 序列化 |
| wal/frame | 固定栈 header、统一 IEEE CRC、marker、reserved flags、完整帧解析/可容忍的 current 不完整尾部；无路径发布 |
| wal/manifest + files | 有界读取与结构/覆盖校验、regular-file/目录约束、不可覆盖新段与唯一暂存名、已验证句柄、活动指针发布 |
| wal/recovery | 只读扫描、sealed 单遍摘要与帧验证、物理 frame ordinal head、恢复持久化屏障、其后才截断 current 不完整尾部 |
| wal/writer + rotation | 预检、前一满段维护、当前帧 write/sync/install、sticky failure；保持活动对象直到完整候选可安装 |
| Engine/WAL adapter | 统一 append、无锁健康句柄、503 非重试、全部提交/维护准入、指标、先 WAL 后 FORMAT 的初始化顺序 |

每个文件继续低于 3000 行；优先控制在数百行。不将故障控制、CLI 或 Engine 依赖反向带入 foundation。

## 不可逆隔离与业务结果

WAL health 为独立可克隆只读句柄，内部共用原子 fence，不借用/重入 Engine WAL mutex。检查位于准入与健康查询，无逐行共享锁。写入 attempt 在首次可能写入文件之前 armed；任何 I/O 错误或 unwind、未 complete 均保留第一次阶段，返回非重试 WAL_RECOVERY_REQUIRED。后续 append/sync/backup 与 Engine 写、checkpoint、维护、backup 均拒绝。已有业务内存/owned snapshot 可读，readiness=false；panic 仍遵循部署 abort、调试 unwind 的既有边界。

参数、帧长度、序号、计数/容量与可预见分配先验证；这些明确的 I/O 前拒绝不隔离、不写 WAL，不占用幂等键。统一 Engine append wrapper 区分无 I/O 的输入/容量拒绝与结果不确定的日志错误，不再让六类提交各自决定 ready。已有存储隔离不变，两者任意失败都阻止下一笔 WAL。

当前业务帧：构造固定 header/CRC 和长度 → 必要时维护上一个已满段 → armed write → 完整 frame → sync_data → 安装 valid_len/last_seq → complete → 返回成功。成功同步之后无轮转、分配或其他可预见 fallible 工作。正常 frame 采用三片 IoSlice 的完整 vectored write，处理任意短写/Interrupted，通常合并为一次 writev；不拼接第二份 payload。

故障 feature 可在 frame 的部分 header/payload、完整写、同步前后、安装前后暂停；其输出与普通 vectored encoder 必须逐字节一致。已写完整但未确认成功的帧可以在恢复后成为合法提交，不能把 sync 错误当作明确回滚；应以原幂等键查询。部分帧只允许从 current 尾部丢弃，完整 CRC/marker 错误绝不自动截断。

## 轮转协议

轮转移到下一笔 append 之前：上次成功帧达到段目标时仍成功返回，下次在写新帧前完成轮转。段目标不是单帧硬上限，单帧硬限制仍 64 MiB；段可超过目标一个合法 frame。轮转被拒绝时该次新候选没有写入，上一提交保持成功。

预检 generation/segment ID/first seq、段数量和 Manifest 编码预算；在 owned current handle 上同步并做有界流式摘要，不重新用路径全量读入。准备 next Manifest 和新空 current，使用 create_new，同步新文件/目录、暂存 Manifest/文件、原子替换/目录同步；直到安装前活动 self.manifest/self.file/valid_len 不改变。阶段 guard 覆盖会改变文件游标或 namespace 的维护，失败隔离。

未引用的编号段不可截断覆盖，也不能直接认定为可删；下次恢复后分配跳过已占用编号，结构允许严格递增 ID 有间隙但不允许 commit coverage 间隙。配置约束目录 entries、Manifest bytes、sealed segments，防止无限 orphan 扫描；本轮保留残留用于恢复/取证，不引入 WAL 自动 GC。反复失败的空间治理仍需专用保留策略。

## 初始化、缺失文件与恢复屏障

初始化顺序变更同时要求真实独占：旧 PID/create_new 锁文件存在“文件已创建而 PID 未完整写入”窗口，另一 opener 可能当成 stale 并删除。改为安全标准库 File::try_lock 持有的内核独占锁，先锁再读写根元数据；LOCK 文件保留、只靠句柄生命周期释放锁，不按 PID 删除，也不以文件存在代表持锁。PID 只作诊断；进程退出由内核释放。主 crate 的 rust-version 与已固定验证工具链对齐为 1.94.1，见 [File locking](https://doc.rust-lang.org/std/fs/struct.File.html#method.try_lock)。原生双架构必须验证同进程竞争、独立进程排他及强制退出后重新获取。旧 PID 协议本身无法提供新旧二进制并发互斥，升级/回滚必须先停止旧实例；本轮不宣称在线混合版本运行认证。

WAL 支持显式 Existing、InitializeEmpty，以及 standalone 的 OpenOrCreate 模式。Existing 不创建丢失目录、Manifest 或 current；缺失任一活动文件是错误，不把数据丢失变成空库。InitializeEmpty 仅接受确证为空的初始化布局：没有业务 frame、sealed 覆盖或非空编号段；残留空首段/已知暂存 Manifest 可按相同协议恢复。无 Manifest 但有非空 WAL，必须拒绝，不能扫描猜测活动集合。

新库先创建并同步首个空 WAL 段，再发布并同步 WAL Manifest、WAL 目录和父目录。Engine 先创建目录并取得独占锁；已有 FORMAT 要求 Existing WAL；没有 FORMAT 时仅允许 InitializeEmpty，并在空 WAL 初始化成功后持久化 FORMAT/CURRENT。这样创建中断可重试，而已有 FORMAT 的数据库丢失 WAL 不会悄悄重建。缺失 FORMAT 但存在非空 WAL 同样拒绝。原来“FORMAT 已写、WAL 未创建”的不可区分旧初始化残留保守拒绝，不猜测此前没有提交。

恢复先只读校验 Manifest 结构、所有引用 regular files、sealed 摘要链与帧数、current 的完整前缀。序号覆盖从 1 连续，descriptor 的 first/last 与帧数一致；durable_head 等于最后 sealed 的 last，current_first 等于其后继，ID 严格递增且 current 不重用 sealed ID。物理恢复 head 由 frame 数得出，set_recovered_head 只允许上层核对完全相等，不允许任意抬高 head。所有运算 checked，边界不依赖架构宽度。

在任何尾部截断或新 append 前，同步观察到的 current、Manifest、WAL 目录及数据库父目录；失败拒绝 open 且不执行该次截断。之后才 set_len 到已验证完整前缀、同步截断并 seek 到结尾，最后创建 Healthy writer。只读 verify 不创建、同步、截断、删除或修复任何文件，也不通过 writer open；允许报告 current 不完整尾部的完整前缀，但不能容忍 sealed 尾部或完整损坏。调用方若先执行 Database::open，仍会进行正常恢复；不能因此宣称管理 CLI 整条路径没有恢复副作用。

sealed 恢复通过单一缓冲流同时校验 frame CRC 与完整 BLAKE3，不先 fs::read 再重读一遍。返回全量 recovered payload 的既有 Engine 接口仍占内存，不能将流式文件摘要等同于全进程恢复 governor 完成。

## 配置、性能与硬门禁

段目标进入 DatabaseConfig 和管理/服务 CLI，默认保持 64 MiB；容量参数由独立 WAL config 拥有。标准帧和 Manifest 格式、CRC 多项式、默认 Raw/Off/positioned I/O 不变，不增加每笔正常提交的同步次数，不凭本轮改动启用 io_uring。root 公开 metrics 包含 WAL fence/阶段、当前段/长度/恢复 head 与配置界限。

先测试 foundation 短 I/O/摘要/fence，再验证 WAL 正常/非法 Manifest/缺失/只读/尾部、全部 append/rotation/open 位置的 Error/unwind/独立 exit，模拟旧/新 Manifest 分支，确认失败后 namespace/字节不再改变与重开原键语义。六类 Engine 提交、HTTP 503/readiness/read-only、备份、原生 x86-64/ARM64 和双向 v1/v5 备份继续是硬门禁；fault feature 和默认产物分目录隔离。

磁盘目录下以 30 样本分别测正常 append、轮转、open/verify，记录 payload/段目标/实际文件读写与缓存条件；vectored 与旧三次写的字节和短写 oracle 先通过，再比较成本。真实 HDD 冷读、设备 ENOSPC/写回失败、电源切断、维护竞争 P99、全进程预算、WAL GC/保留、全产品功能仍分别验收，不能由 process exit 或虚拟磁盘结果替代。

实施顺序：共通 guard/流式 I/O/泛型测试控制 → WAL 格式校验与只读恢复 → 原子 append/轮转/启动屏障 → Engine/CLI/健康准入 → 功能/故障/process/HTTP → 30 样本报告与最终提交双架构 CI。
