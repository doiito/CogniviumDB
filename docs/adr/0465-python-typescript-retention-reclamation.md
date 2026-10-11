# ADR-0465：Python与TypeScript保留代际规划和终态

- 日期：2026-10-11；状态：Implemented，相关L1/L2通过，完整生产验收未完成
- 基线：ed5dd28b；完整方案/全部生产门禁不缩减

## 计划及影响

继0464 Rust/MCP后完成Python同步/异步与TypeScript三个typed helper。
先本设计、旧公共surface缺失反例，再实现/定向L1、功能完成后一次两SDK L2
及实际三客户端到普通daemon的相关E2E。Go/Java新helper、独立catch-up、
原paged慢尾及稳定L3/全部N仍开放，不以本单元代替完整产品。
不改原生/HTTP/WAL/锁/格式算法，不重新运行不受影响的Rust/MCP全模块。

## 模型、公共接口与精度

Python新增frozen模型模块，资源限额复用RetentionInspectionLimits，
generations必须tuple且所有元素是精确非bool u64；返回rows/集合为tuple，
嵌套进展/收据均frozen。plan_retention_reclamation(request)要求显式operation；
reclaim_retention_generations/discard_failed_retention_generations必需request和
keyword idempotency_key，两Client合同完全相同。continuation输入/输出均
完整opaque JSON字符串/null，不重新认证MAC，不自动分页或重启规划。

TS新增readonly模型，u64使用bigint（数组元素/CAS/grace/资源量同样严格），
页/扫描/输出帽/deadline为安全number。planRetentionReclamation要求显式
operation，另两个camelCase终态helper使用原MutationOptions。
所有字段、嵌套limits、数组及options在首次await前做closed own-data snapshot，
拒绝额外/符号/继承字段、accessor、稀疏/额外属性数组；不执行getter。
返回嵌套模型及数组实际Object.freeze，不把readonly声明当运行期不可变。
复用现有integer-only UTF-8 JSON codec，在任何Number转换前拒绝浮点、溢出、
重复（含转义）/未知字段、深度/节点超帽；只在已界定的页计数转换number。

两语言新增终态请求encode/decode公共helper，持久化完整规范wire请求，包含
默认limits/grace，避免恢复时重新猜参数或丢CAS。decode只接收有限完整闭合
wire，不支持未来字段/别名；Python int和TS bigint全u64精确保留。key/可信
身份仍由调用方独立保存，不把请求持久化助手当凭据存储。

## 共通工具与响应合同

新代码分模型/命令及持久化/规划解析/终态解析；两Client只接线，不各复制
一套算法。共通限额、目录token结构、规范key/trace/timeout校验复用或抽取
纯函数，旧scrub/write共用；源文件均<3000行。TS将scrub options纯校验移至
共通contract，保持旧包装函数和语义；新写options独立closed snapshot后
复用规范key校验。不改变通用transport或错误分类。

响应验证与0464一致：policy匹配、rows严格递增/超过输入after、页/扫描帽、
目录revision/epoch和冻结head、token有限形状/进展；兼容state/grace只能
Eligible/Busy或GracePending，其他只能IncompatibleLifecycle。成功计划不是
租约、健康证明或自动删除集合。终态完整operation/原集合/state/非零commit/
规范trace精确验证；fresh必须实际progress，replay必须null；计数和不溢出且
不超集合，Retired等于集合长度，Failed可无绑定；零隔离时bytes必须零。

规划响应帽min(client cap,request.maximum_output_bytes)，终态min(client cap,
8192)，先帽后解析，错误同帽；保留输入帽、更短timeout、预取消signal、
原deadline及服务器权限。规划不接收key/approval，两写恰好原稳定key。
单次调用，无自动重试/轮询/排序/去重/拆批/刷新CAS；BUSY也需调用方决定
是否原键确认。断连/取消/错误不是未提交证明，pending不是purge完成。

## 验证卡

L1：旧Python两Client/TS三helper缺失反例；共享0464 golden精确u64/路径/
body/key、完整请求持久化/幂等恢复、不变业务deadline/有限timeout；所有
请求反例零网络；严格成功、token交错/生命周期/grace/进展算术/null、字节帽、
原错误分类/脱敏/取消单次。Python frozen/tuple和两Client同合同；TS未知/
getter/array holes/原型/符号拒绝及嵌套调用后修改不漂移。

L2：两受影响SDK全模块、strict/lint/typing、可复现包/离线安装smoke（不发布）。
原共通工具消费者包含在全模块内；root只增加实际语言process夹具，编译/
default/原cross/static。新增一个三客户端真实规划/两终态/权限/审计/TERM/
旧token冲突case，closed process inventory20→21；实际新case与旧Python/TS
write/switch/scrub三链，共4。全21/全SDK/production仅稳定L3，不能将清单
或soft skip/ignored计通过。不重跑原生/HTTP全矩阵或Rust/MCP模块。

真实三客户端轮流fresh并跨客户端原key重放；各完整请求、原key、原receipt
保存到测试持久盘供TERM后确认；分配不同目标避免客户端间CAS猜测。错误/
权限不得增加WAL/audit；最后原Active不变，完整verify。保留原失败，修复
只失效相关证据，不在中间补丁重复完整链。源码/runner冻结到handle终态。
Rust1.98.1/原GCC14.2.0及交叉链、jobs2/incremental0、ext4 TMPDIR/8GiB保护；
不改产品期限/帽/并发/样本、不专门清盘、不上云，不冒称物理HDD/双原生。

## 实施结果

686ea0be先设计，852db9af先记录旧surface缺失；6cc2ccc8实现模块与公共助手，
后续只修测试类型/夹具并补实际进程，最终受测0de7352d。378不同合同通过
（49新/329相关），两SDK全模块、可复现包/离线安装、20工具及4条实际语言
进程通过；strict/default/原cross/static通过。21项closed inventory只验其中
4项，不宣称全21/L3/N。详见[验证记录](../RETENTION_LANGUAGE_RECLAMATION_VERIFICATION.md)。
