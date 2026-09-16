# ADR-0212：可恢复的复制来源身份与导出进度控制面

状态：Accepted；来源状态、spool对账、备份恢复与完整发布故障矩阵已实现

## 背景

ADR-0210固定了lineage、source、term、seed与package摘要链，ADR-0211交付了固定WAL范围访问和Engine-neutral单遍Raw导出器。
尚缺的边界不是序列化函数，而是数据库自己拥有的耐久复制身份：若导出入口接受调用方随意传入`lineage_id`、`term`或
`previous_package_digest`，同一数据库就能产生互相冲突但各自格式合法的链；进程重启后也无法判断下一个合法区间。

package发布和source进度不能靠覆盖两个文件伪装成原子事务。package必须先完整耐久，进度才能前移；两者之间崩溃时需要从
不可变spool确定性补做，而不是回扫WAL后猜测。普通数据库打开仍不能隐式创建复制身份。

## 决策

### 1. Provider-neutral来源状态

`replication-api`增加`ReplicationSourceState`，字段固定为：

- 完整`ReplicationSeed`；
- 当前`source_id`和单调非零`term`；
- `exported_head`；
- `last_package_digest`；
- 单调`revision`。

显式初始化要求seed已验证，`exported_head = seed.base_commit_seq`、`last_package_digest = seed.canonical_digest()`、
`revision = 1`。后续batch只有在lineage/source/term/seed digest、`first = exported_head + 1`和previous digest全部相同时
才能推进；相同last/digest是幂等，其余gap、overlap、重排或跨term包全部失败关闭。状态的domain-separated canonical digest
覆盖所有字段与revision，持久envelope同时保存该摘要。

term/source变更只接受显式`ReplicationTermTransition`，必须绑定旧source/term/head/last digest/seed digest且新term严格增大。
它不证明旧主已经被外部隔离；控制面完成隔离后才能调用。transition推进revision但不改变head和摘要链。

### 2. 独立本地控制目录

`replication-local`在调用方指定的独立目录保存`SOURCE.json`，不依赖Engine模型或WAL布局。文件必须是regular file，读取、写入、
metadata、sync和目录sync全部经过caller-owned device governor；JSON有固定小上限、拒绝未知字段、重复键、错误digest、错误revision和
不受支持版本。初始化采用私有temporary、file sync、no-replace link/rename和directory sync，不覆盖已有身份。

更新使用单一固定`SOURCE.next`：先create-new、完整写入并sync，再以原子replace安装`SOURCE.json`，最后sync控制目录。进程内互斥和
数据库`LOCK`保证只有一个writer；残留`SOURCE.next`从不单独成为authority，重开时在验证`SOURCE.json`后删除并sync。若最终文件
缺失，残留temporary不能自动完成首次初始化，避免把取消或失败请求提升为已启用复制。

状态更新容量按allocation unit计费，并持有到父目录sync完成。内存先按最大envelope取得父预算，再分配/解析。任何资源拒绝发生在
namespace mutation前；所有临时文件通过RAII清理，错误不能改写旧authority。

仅测试构建在首次初始化的temporary create/write/file sync/no-replace rename/root sync五个边界，以及更新的temporary
create/write/file sync/replace前/replace后/root sync六个边界提供故障控制器。每一点分别执行返回错误、unwind和绕过析构的独立进程
`exit(86)`。replace之后的错误会fence当前runtime；unwind会毒化writer mutex；二者都禁止同一实例继续使用不确定resident state。
重开先读取唯一`SOURCE.json` authority，再删除temporary，因此只能观察未配置、完整旧状态或完整新状态。若观察旧状态，已耐久spool包
随后通过正常reconcile推进，不能靠故障测试旁路状态机。

### 3. package先行与spool对账

一次导出的耐久顺序固定为：

1. 在Engine一致读屏障和source runtime互斥下读取当前source state；
2. 从该状态唯一派生`RawExportPlan`，调用方只能选择目标`last`、页与资源上限，不能提供身份或previous digest；
3. 单遍扫描固定WAL范围并耐久发布不可变package；
4. 完整重验已发布package；
5. 以该batch推进并耐久发布source state。

步骤3之后、步骤5之前崩溃时，旧state仍是合法authority。重开或下一次导出先调用`PackageSource::next_batch(exported_head)`：若存在
精确下一包，按`ReplicationSourceState::admit`完整验证后逐包推进state；若只存在未来包则报连续性错误，绝不跳过。这样spool相当于
source进度的不可变write-ahead authority，相同冻结范围重复执行会落到相同package摘要并安全补记状态。

已前移state却缺失其最后package属于控制目录与spool不一致，必须失败并要求运维恢复，不能回退head或摘要。删除已引用package需要
独立保留策略和副本确认水位，本ADR不授权回收。

### 4. Engine所有权与备份

Engine增加独立`replication`模块和可选source runtime；普通`Database::open`只探测并验证已有控制目录，不创建。显式enable必须持有
一致读屏障，要求seed base等于当前durable head，并验证提供的初始备份Manifest字节摘要及commit完全匹配；创建成功前不开放导出。

首次seed备份在source identity出现前生成，因此没有摘要环。启用后的后续物理备份在同一个source operation lease下冻结并纳入：

- `replication/SOURCE.json`；
- 若`exported_head > seed.base_commit_seq`，该状态引用的最后一个不可变package的`MANIFEST.json`与`PAYLOAD.bin`。

最后package是恢复锚而不是完整历史归档：它证明恢复后的source state没有领先于spool，并允许从`exported_head + 1`继续产生摘要链；更旧
package能否继续下载由独立保留/副本确认策略负责。备份前必须完整重验锚package与state中的head/digest一致，不能靠目录扫描猜文件。
restore只恢复已有身份，不自动提升term或source。缺少控制文件的旧备份保持可读，但复制API返回稳定的
`REPLICATION_NOT_CONFIGURED`。只读副本不得启用source导出。

### 5. 并发、取消与性能

source runtime operation lease覆盖启用、spool对账、WAL导出、state推进和备份source文件复制；Engine commit lock固定head并阻止同期
retention越过范围。锁顺序固定为source operation→source配置读/写锁→本地控制session（若需要）→Engine
consistent-read/commit gate→WAL只读资源，禁止反向获取。callback只写私有staging，完整WAL回执成功前不公开。

控制状态只有数KiB，不能用SIMD、压缩、Direct I/O或`io_uring`增加复杂度；其成本主要是file/directory sync。性能门禁在持久介质上
分别报告package写入与state fsync，并对不同batch大小测量前台提交等待和复制lag。CRC继续由共通runtime在x86-64/ARM64选择已自检内核；
控制状态只使用canonical BLAKE3。

## 模块细化

```text
crates/replication-api
└── source_state.rs       # identity/continuity/term/revision pure state machine

crates/replication-local
├── control.rs            # bounded governed SOURCE envelope store
├── publication.rs        # package publication only
└── store.rs              # immutable spool source/sink

src/engine/replication
├── mod.rs                # Engine-facing types and error mapping
└── wal_export.rs         # source mutex, barrier, reconciliation and canonical export
```

每个文件继续尽量小于3,000行。协议状态机、文件发布、WAL扫描和Engine协调不得重新合并进`engine.rs`。

## 验收门禁

1. 显式初始化、重复相同初始化、冲突身份、未配置与只读角色全部有稳定结果，普通open零隐式写入。
2. source状态对lineage/source/term/seed/head/previous digest/revision任一篡改均失败。
3. package publish与state create/write/sync/replace/directory-sync每个边界的error、panic和进程退出只恢复旧或完整新状态。
4. package已发布而state滞后时重开自动逐包对账；gap、未来包、同区间异摘要和state领先但package缺失失败关闭。
5. 相同固定范围重试得到相同package digest，且并发导出串行化后不产生分叉。
6. 资源少1 B、容量不足、deadline和取消在namespace mutation前或私有staging内失败，所有reservation归零。
7. 后续backup/restore保留已启用source identity；初始seed备份无摘要环，旧备份不被隐式启用。
8. 原生x86-64/ARM64互读固定source-state和package fixture并运行完整功能门禁；模拟标签不能替代。
9. 持久物理HDD报告分离WAL scan、package sync和state sync，并包含batch大小、cold/warm和前台干扰。

## 未关闭范围

本ADR不实现副本离线generation installer、下载断点、在线query lease切换、package回收确认、网络安全、promotion fencing执行、
自动failover、同步复制、共识或分片。完成source控制面后，高可用需求仍保持Partial。
