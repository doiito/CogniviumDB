# ADR-0221：受管只读副本离线运维 CLI

- 状态：Implemented；外部双原生与物理HDD证据仍由复制发布门禁跟踪
- 日期：2026-09-17
- 关联：ADR-0207、0208、0210～0217

## 问题

受管副本已经具备强校验 seed、连续 package apply、不可变 generation、CURRENT 原子切换、只读服务锁和故障矩阵，但生产入口仍只有 Rust API。
运维人员无法用稳定命令完成初始化、离线推进和发布前验证，也无法得到适合审计的机器可读回执。临时程序容易绕过只读配置、deadline、资源上限、
package 强校验或 generation 锁，并可能把普通数据库目录误当成受管根。

CLI 不能复制 receiver 状态机、page codec、CRC、WAL apply 或 generation 发布代码；这些权威语义必须继续只存在于 Engine、replication-api 与
replication-local。CLI 只负责严格参数解析、配置映射和回执编码。

## 决策

新增 `cognivium-replica-admin`，提供三个显式离线子命令：

1. `seed`：从已经由 backup-local 完整验证的备份建立一个不存在或相同 seed 的受管根；要求 lineage、source、term，强制
   `ReadOnlyReplica`配置并调用`Database::initialize_managed_replica`。
2. `install`：从本地不可变 package spool 推进到精确 package 边界的 target head；先以独立 device governor 打开正式
   `LocalPackageStore`，再调用`Database::install_managed_replica`。没有完整连续链、目标落在包中间、身份/term/摘要漂移、资源不足或已被服务占用均失败关闭。
3. `verify`：以`Database::open_managed_replica`获得根锁、验证 CURRENT/generation/receiver/数据库交叉一致性，执行完整`verify()`后关闭。

所有路径参数必须是绝对 UTF-8 路径。`seed`的目标可以尚不存在，但父目录必须存在；backup、spool和已有受管根必须存在且由下层再次拒绝
symlink/特殊文件。命令不删除、不覆盖、不自动提升 term，也不启动网络服务。

## 资源与时间合同

`install`公开 target head、deadline，以及现有冻结计划的 package/record/page/encoded/decoded、plan memory、apply memory和generation growth
硬上限。所有值必须非零并先通过`ReplicationInstallConfig::validate`；CLI 不提供“无限”值。deadline固定为进程内单调时钟窗口，范围60秒到24小时。
source package store和target generation分别使用其所在设备的正式I/O governor；target的全局资源配置继续由`DatabaseConfig`验证。

`seed`复用backup容量准入和写后回读；`verify`只读且不产生新generation。CLI不增加自己的payload buffer、CRC、解压或WAL frame集合。

## 回执

stdout成功时只输出一行版本化JSON，stderr保留诊断：

- seed：head、generation digest、receiver digest、generation name；
- install：previous/installed head、计划摘要、package/record/encoded bytes、clone bytes和apply memory peak；
- verify：verified head与受管根。

退出非零表示没有可声明的成功。回执不得包含token、业务payload或绝对generation内部文件清单。

## 实施与验证顺序

1. 先让现有seed/install receipt及计划摘要具备稳定只读序列化，不改变字段语义。
2. 实现参数模型、绝对路径与deadline前置校验、配置映射和三个子命令。
3. 增加解析/边界单测，以及真实backup→seed→package install→verify的进程E2E；重复seed/install验证幂等。
4. 执行全workspace测试、strict Clippy、production build、正式文档和3,000行门禁。
5. 原生x86-64/ARM64与物理HDD规模运行继续作为外部发布证据，不用本地虚拟盘冒充。

## 实现证据

`cognivium-replica-admin`已按上述合同实现三个子命令。进程E2E在`${PERSISTENT_DIR}`持久工作区建立真实来源数据库与备份，随后执行独立进程
`seed → install → verify → 重复install`，验证head从1推进到2、一个package被应用、全量verify成功，重复安装返回零package/零clone。
全workspace/all-feature测试、strict Clippy、production构建、正式文档和架构门禁均通过。测试介质不是认证物理HDD，因此不改变外部性能状态。

## 不采用

- 不在CLI手工读取或拼装package、receiver或generation manifest；
- 不允许对运行中的受管副本在线替换CURRENT；
- 不从目录最大head猜测当前generation；
- 不把`verify`成功表述为自动failover、promotion或同步复制；
- 不因CLI存在而改变Raw/压缩、SIMD、Direct I/O或`io_uring`默认策略。
