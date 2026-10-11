# ADR-0468：HTTP追平的有界会话所有权

- 日期：2026-10-11；状态：已实施，HTTP/相关E2E通过，关联L2有构建期限失败开放
- 基线65d673ed；承接0387/0467，不缩减全部功能与生产认证目标

## 计划与设计选择

原生追平已拥有真实实例/lease/累计预算，但其借用Database的线性句柄不能
直接跨HTTP请求存入全局表。本单元完整交付HTTP准备、观察、advance、
prepared激活/回滚、Active刷新、取消与到期释放；五SDK/MCP随后独立设计
接线，不把元数据报告或空操作冒充完整网络追平。

选择每个活跃会话一个有界blocking actor：工作者拥有Arc<Database>，原生
句柄仅借用该工作者栈内Database并一直保留，所有动作复用原生API。
每个Router只有一个槽位、每个槽位一个单元素channel，busy时不排队新的
动作；实际每DB昂贵permit仍由原生API统筹。没有unsafe/static生命周期
转换、自引用结构或另建不限量permit池。避免为网络接线重写原引擎所有权。

actor由Tokio管理的spawn_blocking运行，初次排队也消耗请求原绝对期限。
空闲时recv_timeout到原deadline自动释放；不存在未持候选的常驻工作者。
最后Router owner丢弃即关闭sender，actor结束；不持强Manager引用而形成环。
运行中的原生调用仍有原预算/期限，Tokio原关闭规则等待blocking工作结束。
一个长会话占用一个blocking线程是明确取舍，不宣称OS栈属于响应内存账本。

先提交设计及旧Router七路实际404反例，再做DTO/单槽管理/actor/HTTP接线，
L1收敛后一次受影响L2、新普通daemon E2E、原cross/static。同步更新OpenAPI、
使用指南、追踪和回归验证卡，推送功能分支，不擅自合主线/发布。

## Wire与易用性

七路均POST，真正system的retention.manage授权在path/query/header/body解释
之前。全部application/json、拒绝query、闭合unknown/duplicate。token放body
而不是URI，避免默认请求span记录它；任何Debug也不输出token。

| 路径（前缀/v1/retention/catch-up） | body | 成功 |
| --- | --- | --- |
| 空后缀 | 原RetentionCatchUpRequest：generation/有限limits | session+observation |
| /status | session | 同一固定快照，不重验最新head |
| /advance | session | 同实例suffix后的session+observation |
| /activate | session、显式expected_active（含null） | 原Active操作收据 |
| /rollback | session、显式非零expected_active | 原Active操作收据 |
| /refresh | session | 原RetentionCatchUpResponse，句柄已消费 |
| /cancel | session | released:true，实际worker所有权已释放 |

session是严格32个小写hex编码的16字节UUIDv4（122随机位），仅是不透明
定位符，不能代替授权。每次重新授权并绑定subject/policy generation/context
摘要；未知、错误身份/Router/重启/过期位置统一404，不披露槽位状态。
token不能编辑/移植。响应不包含路径、provider、proof或原始授权材料。
prepare/status/advance响应固定4096帽，无集合；u64精确，不能经JS Number。

非耐久prepare/status/advance/refresh/cancel拒绝Idempotency-Key。两个耐久
消费者要求规范单一key；body不再接受generation/limits或新deadline，必须
使用准备时原generation/limits及明确CAS。调用者预先保存prepare请求、
scope语义、原消费key/CAS；不确定时用原普通activate/rollback HTTP确认。
消费成功/失败/异常均销毁会话，不把易失会话当成幂等耐久收据。仅语法/
身份/准入拒绝发生在执行前，不能销毁别人的会话。

## 原资源、取消与关闭

初次请求的body读取、排队、准备、往返等待和全部后续动作共享一个绝对
deadline，不续租/不补额度。初次期限沿原有限limits/config，默认30秒；
原生允许的配置范围不变。后续body读取/派发/编码均受剩余期限，不接受
新limits。每次HTTP输入/dispatch有限父费，槽位/control/channel元数据另
预付8192字节；真实candidate/lease/permit/原工作与device账本始终由原
句柄持有。响应Bytes继续沿原encode/failure owner保费到body最后clone。

Manager锁只管理小元数据与sender，禁止在锁内原生调用、I/O、等待或销毁
候选。同一会话最多一条queued/executing命令；busy返回503而非无限排队。
worker完成后先销毁所有候选/输入，再移除准确匹配槽位并通知done。
期限/错误/unwind/worker退出/Router Drop均有RAII结束清理，不重开base或
自动重试。错过响应只能等待原到期或显式取消，不为客户端无界保活。

cancel在授权后原子撤销槽位并关闭sender/设置取消标志，阻止后续命令；
等待实际actor完成后才返回released:true。等待不延长原期限，超时不能
伪报已释放。空闲actor立即醒来释放；排队或准备中的调用在安全边界停止。
原生调用已经开始时不强制中断内核I/O，已开始的激活/回滚可能完成提交或
fence，取消不撤销耐久效果；按原key确认。丢失HTTP接收者在work完成后
销毁会话；响应发送后的网络断开可能留到原deadline，明确不是即时中止保证。

只读副本允许准备/status/advance，消费仍沿原只读拒绝。Active刷新仅原生
observed-prefix证书，无WAL/audit/Catalog水位或fence改变。Ready/Retired
消费沿原Integration participant/digest/CAS/最后suffix帽及全部WAL规则。

## 模块与验证卡

control-api/session.rs存wire ID/DTO/校验；api/retention/catch_up.rs仅HTTP
准入与分派，catch_up/manager.rs、worker.rs、command.rs按所有权拆分。
AppState仅新增可Clone的manager，Engine只增加crate内scope摘要访问器，
不变更原生候选算法、permit生命周期、格式或Integration事件类型。
新增模块继续算法中立/工厂SPI/3000行架构门禁。单槽不是全局无界HashMap。

L1：真实旧404；七路径授权在UnreadBody之前、严格JSON/token/CAS/重复/
浮点/u64、禁止query/key；实际Ready/Retired/Active及同实例零重扫、suffix
正确、预算不刷新、状态不伪造；槽位/忙/父费/响应clone、错误身份/上下文/
restart token、角色/CAS/readonly/fence/tail/损坏/到期；取消空闲/排队/执行中，
HTTP abort、Router Drop、实际block queue与原deadline、unwind全部归还。
验证cancel确实等待真实ownership，不以标志或metadata消失替代释放证明。

新HTTP消费全部WAL Error/Panic切点2角色×10×2=40，原native故障矩阵
也相关回归。新普通daemon E2E覆盖完整准备→advance→激活→第二代→回滚→
Active刷新/取消、权限/真实lease/审计及TERM原key/旧token失效；closed
process清单从22扩23并严格核验，不拿列出清单冒充全部运行。

L2稳定一次：DTO、默认并发完整API Retention/原生control/runtime/projection/
catalog、恢复/backup/物理回收直接消费者，当前普通daemon新E2E与原build/
switch/scrub三链；严格/default/原ARM64 cross/OpenAPI/架构/格式。SDK/MCP
尚未改不重跑全客户端。旧源码及旧普通产品证据不能替代当前HTTP源码。

Rust1.98.1/原GCC14.2.0及原ARM64链、jobs2/incremental0、持久ext4和8GiB
容量保护；不专门清盘/上云。执行中冻结HEAD/源码/docs/runner，精确handle
终态和失败留存，L1先局部收敛，不每补丁重启重型L2。
稳定完整管理批次再全23/全SDK/production L3；双原生/互换/物理HDD/真实模型/
30对性能/长稳/安全全部N及原paged慢尾根因均开放，不降低原参数或样本。

## 实际结果

a06613e4设计/旧七路404反例，ad2ce5fb实施；0b5e5a51完整关联验证，
最终e8ca600e将六个宏签名等价显式化以满足原授权架构门禁。380不同通过
（25新/355相关），另1个原构建期限回归失败；完整相关L2未关闭。HTTP91、
新40 WAL、当前普通daemon新旧四实际E2E与strict/default/原cross/static
通过，closed inventory23不等于全23运行。取消确实等待原生候选退出；
执行中取消不撤销已开始的耐久提交。完整日志、等价证据、失败与开放门禁
见[验证](../RETENTION_HTTP_CATCH_UP_VERIFICATION.md)。后续按[0469](0469-retention-prepared-deadline-reachability-diagnostic.md)
先诊断，不以隔离成功/放宽期限/反复全量挑绿关闭失败。五SDK/MCP仍未接线，
未合主线/发布，execution_ready=false。
