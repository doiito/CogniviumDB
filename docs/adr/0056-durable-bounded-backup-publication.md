# ADR-0056：有界备份复制、持久发布与独立完整性校验

- 状态：Accepted；先设计后实现
- 日期：2026-09-10
- 前置：ADR-0038/0042/0048/0052/0055

## 问题与实施顺序

当前 backup 固定提交锁和 storage maintenance lease，包含连续 WAL、活动 Base/Run 与保留索引 generation，但复制后整文件读入计算 BLAKE3，索引先物化整代再重新 publish。仅同步备份 Manifest 与输出根目录不足以证明复制的数据文件、子目录和输出父目录已经持久。独立备份 Manifest 尚没有消费者，常规 verify 会打开数据库并可能恢复/重建文件，不能充当原备份的只读文件完整性校验。

按共通流工具 → 独立备份 provider → provider 文件证明导出 → Engine 集成 → CLI/故障/进程/E2E/性能/双原生门禁顺序实施。不改变完整产品要求：增量归档、远端 RPO、加密与密钥身份、database UUID、外部对象一致性点、删除/legal hold、可选省略索引、无阻塞在线复制、设备 QoS 与长期保留另有完整需求，不能用本 ADR 的物理全备份替代。

## 边界和模块

- common/stream_io 增加 exact-length BLAKE3 copy；64 KiB 固定 scratch，处理短读写、Interrupted、WriteZero、提前 EOF、多余尾字节及 checked count，不合并整文件。摘要覆盖实际写入的字节；目标 sync 和文件身份由 provider 负责。
- 独立 backup-local 只依赖 common/serde 与测试基础，不依赖 Engine、索引算法或 storage-local。拆分 model/路径与清单校验/publisher/verifier/fault/tests。文件清单来自调用者固定的 snapshot，而非目录扫描猜测源活动文件。
- artifact-local 导出经过身份/Manifest 摘要、目录集合、尺寸与总量验证的文件级计划；payload 摘要在复制时校验，不物化 generation。现有 open 复用同一元数据验证逻辑，再为现有索引 API 装载 payload，不削弱原校验。
- storage backup lease 保留现有完整结构/覆盖校验，并导出绑定中的文件 size/BLAKE3；整个复制期间继续持有 lease。WAL 保留完整 1..S 连续历史，不用局部最大水位推导截断点。
- WAL decoder/scan 提供复用现有解析器的逐帧 visitor，原恢复 Vec API 保留兼容；只读备份验证每次最多保留一个受 64 MiB 帧上限约束的 payload，不另建弱化的 CRC 解析器。此项不等于全 Engine 恢复已实现流式内存治理。
- Engine backup 从 operations.rs 拆到独立模块，协调 snapshot、来源证明与目标语义校验；共通 publisher 不理解 WAL/业务 payload。

## 清单、预算与路径

保留 BACKUP-MANIFEST.json v1 的 format_version/commit_seq/created_at/files，以及每文件 bytes/blake3，以兼容已有合法备份。新增严格 Deserialize：未知版本、重复文件 key、非法 digest、路径穿越/绝对路径/空组件/反斜杠/控制字符、文件与目录前缀冲突、把完成标记列为数据文件均拒绝。使用正斜杠规范相对路径，端序和文件数据不依赖 CPU 架构。

默认清单上限 16 MiB、65,536 文件、131,072 总目录项、单路径 1,024 字节/16 层；配置必须有界且先验证。累加文件字节使用 checked u64，预算限制清单与目录内存，不限制数据库容量为进程地址空间大小。序列化/反序列化和目录遍历在上限内进行，不能先无限分配再检查。

源数据和备份父目录必须由受信任操作员独占管理，不支持与恶意本机进程竞争修改 namespace。检查目录链和普通文件，拒绝符号链接及特殊文件；不把路径检查宣称为跨进程 openat 沙箱。目标必须不存在，create_dir/create_new 拒绝覆盖；在受支持的 Unix 平台，输出目录以 0700、数据及 Manifest 文件以 0600 创建（umask 可进一步收紧），不因复制丢失源保护而向其他用户开放。跨用户移交由操作员显式授权。不复用失败目录，不自动删除取证文件。

## 发布协议

1. 固定 commit S、健康状态、WAL head/长度、storage lease 和未 Reclaimed 的索引绑定，预检来源、路径/元数据预算和目标父目录。所有错误在可能时先于输出创建。
2. 创建新输出根与计划需要的目录；逐文件 create_new，64 KiB 单遍源复制并计算 BLAKE3，核对固定长度/可用来源摘要，sync_all，然后以同样有界缓冲完整读回目标并核对摘要。读回可能命中 OS cache，不是绕缓存介质认证；不能仅把成功 write 调用当作目标校验。索引 Manifest 原字节复制，不重新编码改变其身份。
3. 在未发布目标上用共用 WAL visitor 验证头/帧/封口摘要、完整尾部、物理 head=S 和业务记录序号；FORMAT/CURRENT 固定身份亦核对。源 storage 的完整结构/覆盖验证及复制摘要提供 Base/Run 证明。遇损坏不发布完成标记。
4. 自最深层向上同步所有已创建目录，包含输出根；同步输出父目录，使输出目录项先于完成标记耐久。
5. create_new 临时 Manifest，以有界 writer 编码、完整写入、sync_all；rename 为最终 Manifest，sync 输出根，最后再次 sync 父目录。仅完成全部同步后返回成功。

任意错误/取消/unwind/exit 保留输出。最终 Manifest 缺失表示不完整；rename 后错误意味着目标发布状态不确定，不能把错误当作“备份肯定不存在”。这不污染源数据库 writer：备份失败不让已确认事务回滚，也不对源设置 WAL sticky fence。已有目录包括失败目录均拒绝重试覆盖；使用新的输出路径。

## 只读 verifier 与恢复

新增 verify-backup --directory，仅打开已存在普通文件，不调用 Database::open，不同步/截断/重建/创建锁文件。先有界读取并严格验证完成 Manifest，再校验清单与磁盘实际普通文件集合（忽略明确列出的数据库运行时锁文件；不忽略任意未知数据）、每文件长度和流式 BLAKE3，拒绝缺失/额外文件、链接、特殊文件及所有预算溢出。空目录不构成额外数据，仍计入目录预算。

报告声明 file-integrity 范围及 snapshot，不冒充业务逻辑恢复验证、签名认证或断电耐久认证。旧合法 v1 Manifest 可校验；调用者应先验证不可变备份，再复制到新恢复目录，运行数据库语义 verify 和业务恢复演练。恢复目录开始写入后原备份 hash 不再是实时数据库证明。跨架构 E2E 在首次 Database::open 前执行 verify-backup。

## 验证与性能

- 共通 copy 与独立 BLAKE3 oracle 对拍 0/边界/多 buffer，读写 short/Interrupted/零写/错误/长度增减，最大请求 buffer 64 KiB。
- 清单/目录攻击矩阵：重复 key、未知字段/版本、错误 hash/size、路径规范化、前缀冲突、链接/FIFO、缺失/多余/嵌套、超限/溢出、旧 v1 合法夹具；只读前后 namespace 逐字节不变。
- 每次 file create/copy/sync、各级 directory sync、Manifest create/write/sync/rename/root/parent 边界的 Error/unwind/独立 exit；覆盖第 N 个文件和目录。不完整目标拒绝，已发布目标校验全部依赖；错误后源仍可提交/备份至新目录。exit 不等于物理断电。
- 未 checkpoint WAL tail、非均匀 v5 Base/Run、旧 WAL/v2 WAL、Raw/adaptive、索引 generation/历史/幂等、源损坏与备份损坏、并发维护 lease；完整单元/集成/E2E、production 构建、默认注入排除和原生 x64/ARM64/双向备份 CI 均不得削弱。
- 持久 ${PERSISTENT_DIR} 上 30 样本记录相同字节复制和校验、大小/文件数、用户态缓冲上限、进程 I/O、fsync/目录工作与持锁时长。单遍复制可减少用户态整文件分配，但不预设优于内核 copy/reflink 的吞吐；增加的耐久屏障与 WAL 验证成本必须单独报告。Virtual Disk/热缓存不冒充真实 HDD 或 ARM64 性能认证，不因此启用 io_uring/Direct I/O 或改变压缩默认。
