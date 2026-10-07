# ADR-0391：Retention 固定源与构建工厂

- 状态：Partial；第一步88f91021已随59e37fe5合入；第二步静态登记绑定8f1f15df在独立分支专项通过，build执行及公开构建仍待实现
- 日期：2026-10-07
- 基线：ADR-0390 `08d23376`，主线集成`39ab5add`；主线`1af82bb7`整链失败，ADR-0392另行修复
- 关联：原始方案23.5、ADR-0387第3～4步

## 1. 当前差距

打开工厂已真正接入，但Engine的retention_projection/profile仍返回分页ExternalSourceShape，
使其他算法必须先接受分页编码统计。Schedule和Chunk分别扫描同一Resource authority，
profile时产生一次可避免的重复遍历。真实生命周期测试仍手工创建分页producer、解释私有
publication receipt；公开register/build不能复制这套物理接线到控制层。

构建和打开的内存/工作/I/O、固定source pin、发布后的重开、Ready前崩溃恢复必须一起设计。
本ADR不把固定源或trait定义当作整个构建工厂完成，不提前暴露register/build HTTP。

## 2. 模块与实施顺序

1. 先交付算法中立固定代际源：retention-api::source提供代际source SPI（单表scan及全表scan）、
   只读authority binding。Engine capture只产生固定逻辑source，不生成physical shape。
   分页adapter负责profile和保留原四表source入口；Engine真实生命周期测试走新边界。
   全表profile共享一次Resource visitor，原Schedule/Chunk记录语义、四表统计和规范字节不变。
2. 统一工厂注册身份，扩展登记配置绑定和build计划/执行：open与build在同一最多64项的
   冻结注册表，以同一provider ID、格式、能力和父池定位；不建立第二份可漂移的注册表。
   物理adapter消费固定逻辑源，封装External Sort、workspace producer及私有receipt解释。
3. 接入Engine锁外build和候选重开，随后按ADR-0387完成Ready前恢复、短锁幂等提交；
   Ready/Retired opener、共享lease和公开控制面按真实依赖接通。仅阶段1完成不关闭后两项。

## 3. 固定源与融合扫描

代际source是受信Rust provider对象，不是客户端可提交的source digest。`authority()`绑定
非零head和规范BLAKE3摘要；Engine从真实storage snapshot的coverage生成，source对象
拥有snapshot pin直到最后使用者释放，不依赖可变Engine mirror。

`scan_table(table, deadline, sink)`保留单表重复访问合同；`scan_all(deadline, sink)`允许记录
按任意表顺序交错，必须每个逻辑记录恰好一次。调用方明确区分全表与单表，不能用任意首表
profile推断所有表。false必须停止整个扫描（不能继续另一个表），sink error必须原样传播。
所有入口检查同一个绝对deadline；空表/空代际也检查期限，不因没有callback绕过期限。

Engine全表Resource visitor按实际payload只投影到Schedule或Chunk，避免双重投影/分配；
Evidence和Claim仍分别流式访问，Claim展开时每项检查停止/错误。不在全表scan中积累Vec。
字段身份、future sequence、tenant、legal hold和legacy无deadline行为沿用已有纯投影函数。

分页profile一次全表scan，分别累计四个shape；随后为构建提供绑定同一Arc source的四个
单表视图。profile的规范key/value字节仅在adapter计算，Engine不解释page/shape/codec。
checked计数/字节溢出、错误表和source binding漂移失败关闭。profiling临时规范编码空间
在扫描前向调用者同一父池reserve，source对象metadata在capture前收费并跟随Arc所有权。
底层SnapshotReader已有pin和资源治理继续保留，不把source metadata预留宣称整个authority
扫描物理I/O/解码内存已累计计费；完整构建的跨阶段硬预算仍须在后续步骤闭合。

## 4. 登记与构建工厂合同

静态bind阶段只规范化受限options并绑定服务端generation/head，禁止source/artifact I/O；
返回descriptor和规范provider config。不能把profile后统计写回已登记config或改变其摘要。
分页config保留声明上限，精确源shape只属于私有build plan；其他算法无需复制这些物理参数。

build prepare先静态准入并取得固定source，再允许受治理profile I/O，禁止提前创建scratch/final。
同一绝对deadline覆盖capture/profile/sort/write/staging scrub/published reopen，不重置计时。
冻结计划必须包含descriptor/config digest/authority、workspace上界、external scratch、memory
峰值和必要重开空间；私有数据持有同一父池reservation，不因克隆预算获得额外限额。
prepare与consume之间再次复核计划及当前可用量，和ADR-0390一样不把瞬时probe当长期预留。

调用ArtifactStore.publish_workspace前验证完整seed；adapter负责把物理publication receipt
验证并归一化为逻辑authority/verification/publication digest。通用层不做具体类型downcast，
也不依赖crate的枚举分支。保留共通Store staging、无覆盖rename/fsync、capacity governor和
External Sort scratch ownership；不复制存储实现或新建孤立预算。

通用执行必须在发布成功后通过同一注册表真实range重开并FullArtifact验证，才产生只可由
受检路径构造的候选结果。staging proof不能代替重开；source pin及准备收费跨整个步骤存活。
失败不能删除旧Active或已耐久引用的制品；发布后Ready前孤儿按ADR-0387的精确身份恢复。

## 5. 验证与性能边界

阶段1测试：独立全表/逐表oracle统计逐项相同；空代际、混合表、源身份漂移、错误/停止/
过期及低内存先拒绝；source pin/收费随所有权释放。真实Engine固定source在后续写入及
mirror清空后保持原结果；修改/删除后的历史head不能静默换成当前head。
融合Resource visitor必须有可观测调用数证明，不能仅看运行时间猜测减少扫描。

阶段2～3另加注册配置/计划/receipt漂移、跨阶段预算耗尽、发布/重开失败及Ready前崩溃矩阵；
真实四表publish→open→catch-up→install/reuse和备份回归，非功能报告后续绑定实际源码。
使用固定Rust1.98.1/GCC14.2.0/ARM64 musl链、持久ext4、专属target、8 GiB安全线；新文件
保持3000行以内，架构门禁覆盖Engine固定源模块无分页依赖。主线正在验收，不修改它。

融合遍历只证明减少一次逻辑Resource扫描；不承诺物理读减半、HDD吞吐或P99改善。
编译/功能测试期间不做性能采样；完整性能、原生双架构、物理HDD、RSS/安全/长稳仍开放。

第一步138项组件/Engine、严格Clippy、固定ARM64交叉及静态门禁通过，详见
[固定源验证](../RETENTION_FIXED_SOURCE_VERIFICATION.md)。主线另有ADR-0392预算域修复，
须合并后重验，不把此专项当作覆盖已知主线workspace失败。

后续ADR-0393已实现静态options绑定、同一注册表原生配置复核和布局可构建性检查，
255项专项通过，尚未合入。详见[配置绑定验证](../RETENTION_CONFIGURATION_BINDING_VERIFICATION.md)。
source profile后的私有build计划、workspace执行及发布后验证仍按本ADR第二、三步推进。
