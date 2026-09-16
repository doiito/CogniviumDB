# ADR-0208：经验证的副本初始快照种子

状态：Accepted

## 背景

ADR-0207 已经使一个独立 database generation 能以不可绕过的只读角色服务，但仍缺少从一致备份生成该
generation 的生产入口。普通递归复制没有固定文件集合、逐文件摘要、容量预留、耐久完成标记或源漂移检测，
不能作为副本初始化协议。

本 ADR 实现初始 snapshot seed。它不增量传输 WAL，也不在线替换正在服务的 generation；这两个能力需要后续
独立协议处理连续性、lease、滞后和 fencing。

## 决策

### 1. 唯一输入与输出

输入必须是通过 `BackupManifest` 描述的完整物理备份，输出必须不存在且其父目录已经存在。源与目标不得相等、
互为祖先或后代，避免输出目录改变源 inventory。seed 不覆盖、不合并、不就地修复，也不接受符号链接或特殊文件。

### 2. 两阶段验证与复制

1. 在读取任何 payload 前，以既有上限读取并验证 manifest、目录 inventory、文件长度和 BLAKE3。
2. 从已验证 manifest 构造冻结的 `BackupPlan`，每个源文件绑定预期长度和摘要。
3. 复用备份 publisher 的目标设备容量预准入、私有目录、顺序 bounded copy、源摘要复核、目标写后回读、逐文件
   sync、目录自底向上 sync、Manifest temporary/rename 和父目录 sync。
4. publisher 在完成标记前已对每个目标文件做写后回读和摘要复核；完成标记耐久发布后，seed 再执行完整目录
   inventory、文件和 manifest verify，并要求源、发布结果与重读 manifest 三者相同。只有 seed API 成功返回的
   目标才允许启动副本。

源在第一遍验证后发生变化时，第二阶段长度或摘要复核必须失败。发布前失败没有完成标记；若完成标记发布后的
最终重读因外部并发篡改失败，API仍返回失败且目标禁止使用。重试必须使用新的目标路径，避免猜测不确定发布状态。

### 3. I/O 与性能边界

库入口接受 caller-owned `BackupIo`，可分别治理源和目标设备；便捷入口保守共用一个 governor。复制保持大文件顺序
读写，不引入小块随机 I/O、额外压缩或解压，也不改变数据库文件字节。目标空间按 allocation unit、目录和 Manifest
精确预留，并保留紧急余量。

CLI `replica-seed` 暴露该操作并输出目标 BackupManifest。seed 完成后运维方使用
`--access-mode read-only-replica` 打开输出；不能在 seed 尚未完成时启动服务。

## 验收

1. seed 目标的 manifest 和全部数据库文件与源一致，目标可 verify、数据库 verify 并只读查询。
2. 已存在目标、嵌套路径、符号链接、缺失/多余文件、长度或摘要损坏在完成标记前失败。
3. 源复制期漂移由绑定摘要捕获；目标没有合法完成标记。
4. 容量、I/O、内存和故障注入保持既有备份 publisher 的守恒合同。
5. production HTTP E2E 从 seed 输出启动只读副本，拒绝写入后 WAL 字节不变。

## 未关闭范围

- 网络上传/下载、认证、加密和断点续传；
- database UUID、primary identity、term/fencing token和跨包连续性；
- WAL shipping、在线 generation 切换、query lease、旧 generation 回收；
- promotion、旧主隔离、自动 failover、同步复制、共识和分片。

因此该能力只把高可用路线从“只读角色”推进到“可验证的初始副本种子”，仍保持 Partial。
