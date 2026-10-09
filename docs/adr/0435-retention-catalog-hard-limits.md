# ADR-0435：Retention历史目录硬限制及恢复终态准入

- 日期：2026-10-09；基线9e1da89a；状态：本单元L1/L2及strict/static/cross通过
- 归属：ADR-0387完整生命周期的前置单元，不替代公开写控制面或生产认证
- 配置：[运维说明](../RETENTION_CATALOG_LIMITS.md)；证据：[验证记录](../RETENTION_CATALOG_LIMITS_VERIFICATION.md)

## 范围与决策

ADR-0433已按原父池收费常驻历史，ADR-0434已实现内部中断发布恢复；仅有
内存拒绝不能表达运维允许的历史规模。本单元补齐四个独立、有限的u64配置：

| 限制 | 默认值 | 计数语义 |
|---|---:|---|
| maximum_history_generations | 65536 | 全部历史，包括Reclaimed墓碑 |
| maximum_live_generations | 1024 | total减reclaimed；Failed仍占用 |
| maximum_building_generations | 16 | 当前Building；不是并发构建permit数量 |
| maximum_provider_config_bytes | 67108864 | 全部历史config逻辑len之和，包括墓碑 |

四项必须非零且building≤live≤history。允许比单条config上限更小的总额，
以便部署只接受小配置。u64保证x64/arm64配置一致；所有计数checked算术。
逻辑len配额与ADR-0433的实际capacity/结构原父费用同时有效，互不替代。
不增加原内存/I/O/deadline、不修改默认并发或任何命名门禁样本。

历史不自动删除或覆盖；Reclaim/Discard只释放live，不释放历史或config。
Ready替换冻结Building只释放building，不新增历史/config。直接插入Ready也
必须受限制。达到累计上限后应明确拒绝新代，运维评估后提高配置且仍受原父池
限制；不能用重启、回收、失败或幂等重试绕过累计真相。

## 模块/API与复杂度

- `retention-catalog/limits.rs`集中定义RetentionCatalogLimits、默认值、验证及
  对固定summary的O(1)比较；不遍历records、不clone配置、不增加第二份计数。
- Catalog增加with_memory_and_limits、limits和独占`set_limits(&mut self)`。
  原with_memory/Default采用有限默认值。配置无效先于metadata父费分配拒绝。
- prepared共同入口在reserve/clone前检查prospective summary；拒绝码
  RETENTION_CATALOG_LIMIT_EXCEEDED为retryable，Engine原映射输出Backpressure。
  prepared绑定原Catalog identity、revision及完整limits快照，独占变更policy后
  旧prepared不能apply；配置变更不伪造耐久revision或失效正常读取游标。
- Register/Ready/Fail原WAL前准入复用该入口；下降状态转换不会增加受限计数。
  同revision多个准备对象仍只有首个可提交，其他stale，不超售已提交配额。
  无新增等待队列或锁；现有commit gate/原父峰值继续约束临时准备对象。

## 恢复边界

本地操作配置不是持久wire，WAL/pack/backup/provider格式均不变化。
过去Building/live峰值可大于当前配置而最终已回收，逐前缀执行当前瞬态上限
会误拒绝合法历史。Engine私有恢复State先采用live=building=history上限的
临时policy，**历史/config原上限及原父池从首条记录持续执行**。validated WAL
head及状态完整后，通过唯一Arc所有权设回配置policy并校验最终计数；失败不
返回Database、不装Active、不进入Ready，校验在projection migration之前。
offline/online verify也采用相同恢复及终态校验，不报告valid=true后才检查。
私有恢复State不发布给调用方；Arc不唯一时失败关闭，不以复制目录绕过所有权。

打开过程既有WAL尾恢复可能先修复Storage；本单元不承诺所有拒绝绝对零磁盘
变化。无效配置在任何filesystem创建前拒绝；正常新写配额拒绝在WAL/Storage/
audit/receipt前且目录及费用不变。完整一致磁盘上的超额重启应保留现有文件。

## 配置与可观测性

DatabaseConfig增加retention_catalog_limits，统一validate_config覆盖open和verify。
daemon独立retention_catalog_options模块flatten四项`--retention-catalog-max-*`
及COGNIVIUM_RETENTION_CATALOG_MAX_*环境变量，默认只从共通常量引用。
JSON metrics新增当前限制和固定summary，已有专属health继续报告占用；不改
闭合的retention health DTO或要求全部SDK同步wire变化。CLI在创建目录前验证。
本单元不提供HTTP调大上限、历史压缩或自动扩容。长稳注册窗口预检、公共
生命周期permit/gate/identity及相应SDK/MCP写接口仍属后续完整批次。

## 验证计划与影响范围

负责人：主代理；生产文件：Catalog limits/prepared/lib、Engine config/state/
recovery/verify/metrics、daemon选项；直接消费者：Register/Ready/Fail耐久提交、
replay/checkpoint、backup恢复、verify及daemon配置。旧结果不证明新增policy。

- 先commit设计；仅加入policy API与真实注册越界测试，在未接准入的实现上实际
  失败，保留终态；编译失败不算行为反例。之后实施quota enforcement。
- L1：四项各自exact/one-over；无效/overflow；config墓碑不释放；Failed占live；
  Building→Ready只替换；直接Ready；原父reserve/peak不变；prepared并发stale及
  policy变更绑定；低配恢复终态接受/拒绝；无效配置零目录；CLI边界。
- 稳定单元L2：Catalog全部；Engine retention catalog/control/runtime、recovery、
  backup相关；实际WAL前拒绝检查全磁盘/水位/summary/费用，重启/verify/backup
  恢复终态校验；daemon选项及实际进程拒绝无效配置。原默认并发、不串行挑绿。
- L0/strict：受影响crate、root lib/tests/bin及default配置，fmt/架构/正式文档/
  原脚本arm64 cross。冻结源码/HEAD/runner，Cargo JSON绑定实际程序和SHA；
  编译与执行wall分开；失败保留，只补受影响范围，不重复已有效结果。
- 完整生命周期批次L3及N仍必须：双原生/互换、物理HDD、长稳/RSS/P99/30对、
  完整Ready进程故障、安全/fuzz及全部原始功能。虚拟ext4和cross不替代这些门禁。

风险：有限默认值是新增运维拒绝policy，不是新存储算法；现有超过默认历史的
部署需明确配置并受原父池约束。需要用户可理解的错误和容量说明，不静默淘汰。

## 实进程锁元数据合同补充（先于测试修正）

15fe0dad的Catalog新9、Engine新8和CLI新3通过；实daemon反例在第三步
最终配额拒绝后失败。完整文件映射仅LOCK摘要不同，WAL/MANIFEST/CURRENT/
FORMAT均相同。`initialization::DatabaseLock::acquire_with_mode`原代码在取得
排他inode锁后truncate/write/sync当前进程ID及换行；新进程正常更换owner，
与quota无关。本单元未改此代码，不能把同进程重开不变推断成跨进程LOCK不变。

保留失败。仅修进程测试：取得真实child PID，独立严格断言旧LOCK等于父PID
及换行，新LOCK等于该child PID及换行；只从两边完整文件映射移除这个已证明
的owner成员，再比较所有其余路径/字节摘要。有效配置成功verify后同样验证
对应新owner和完整耐久前缀，不能任意忽略其他文件/格式/缺失。无效配置仍须
根目录不存在，原30秒进程终态期限、准入错误码和父池/并发不改。
生产实现/原工具链未变化；精确补验原进程反例，再继续未执行L2及strict/static。
