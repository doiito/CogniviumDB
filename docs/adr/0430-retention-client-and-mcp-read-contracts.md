# ADR-0430：Retention类型化客户端与显式MCP管理读取

- 日期：2026-10-09
- 状态：Accepted / Rust与MCP读取单元专项通过；其他语言及完整生命周期仍待交付
- 负责人：当前实现代理
- 输入：ADR-0429已提供Engine/HTTP list/get/health，分支e5e61e57

## 目标与边界

继续完整生命周期公共控制与Agent易用性，不重新实现目录、鉴权或存储。
先贯通直接依赖的Rust网络客户端与MCP，再交付Python sync/async及TypeScript
同合同。完整目标还包括写控制、历史预算、恢复、取消回收及全部生产认证，
本单元不将公共读取等同完整Retention。其他语言的新接口覆盖仍明确待交付。

## 模块和依赖

Rust client增加retention_read模块，只依赖算法中立retention-control-api。
复用既有Transport、版本/媒体类型/错误信封、凭证及deadline，禁止依赖
Catalog、Engine或物理provider。三个Endpoint构造器集中在retention_endpoint
小模块，复用现有百分号编码及固定GET无body原语。原业务端点行为不变。

Client公共方法retention_generations、retention_generation、retention_health返回
严格DTO；参数在网络前验证。续页请求显式设置continuation，不隐式重试、
循环扫描或409后重开。提供小型续页编码helper，不引入无界collect/pager。
列表单次不超过256 rows/4096 examined/128 KiB，get/health不超过2048 bytes。

在既有Client.execute下抽取有界execute内部入口，max_response_bytes为
配置上限与单次业务上限的较小值，在Transport流读取前传递。对自定义Transport
返回body仍在JSON解析前检查，避免只依靠可注入实现遵守合同。deadline_ms是
服务端执行上限，独立于网络timeout；网络沿用配置或显式RequestOptions上限，
不可延长配置。通用execute保持原默认上限，不改变其他业务合同。

响应校验：严格字段/枚举/u64，list大小、examined、升序唯一、filter一致；
token版本/非零位置、revision/filter与页一致，位置不倒退，输入续页的epoch/
revision保持一致。客户端不认证MAC，不把token视为权限。服务器授权及MAC
仍是唯一权威；任何违反响应合同为Protocol，不映射成调用者INVALID_REQUEST。

## MCP易用性与精度

新增三个只读工具cognivium_retention_generations、cognivium_retention_generation、
cognivium_retention_health，全部默认关闭，仅精确allowlist显式启用。当前默认
read-only业务工具集合、resources/read readiness语义不变。工具启用不是授权，
仍使用绑定HTTP credential，服务端必须system scope且有retention.read。

独立retention_read模块负责闭合input/output schemas、参数decode、typed Client
调用与结果wire；server只增加dispatch分支，adapter只增加三个薄委托。
复用原MCP JSON深度/节点、准入、取消、EOF drain、总timeout、完整结果bytes
与错误脱敏机制，不增加未计量后台任务或隐式调用。

MCP页面参数为平面字段，与HTTP同限额；get generation为规范十进制字符串，
避免Agent宿主number截断u64。MCP返回所有u64 metadata/health/revision为十进制
字符串，examined及小限额仍为安全整数。continuation返回原固定DTO的紧凑JSON
字符串，由Rust准确编码；调用者直接原样回传，不解析MAC或改写数字。Rust SDK
保留原生u64。Python/TypeScript后续必须复用golden；TypeScript不可静默舍入。
health只是轻量观察，不是scrub证书或跨锁原子快照。

## 共享合同与后续语言

增加v1-retention-read.json单元扩展清单/fixture，明确本轮Rust/MCP消费者；
现有五语言核心v1-endpoints覆盖集合不虚报新增端点已经跨语言完成。
后续Python/TypeScript扩展使用同一个fixture，严格校验、独立小模块及有界
迭代，Go/Java完整公共辅助覆盖另行核对；不复制授权或物理目录。

## 影响和验证卡

- 生产文件：client局部execute/endpoint原语及新模块、MCP capabilities/config/
  adapter/server分支及新模块；本地逻辑DTO依赖和lockfile，无第三方升级。
- 直接消费者：Rust客户端用户、MCP adapter/stdio、真实HTTP daemon。
- 主要反例：未知/重复字段、限额/编码注入、错误信封/媒体类型、409无自动
  重试、输出超限、filter/revision/epoch错配、空筛选页推进、u64::MAX精度、
  默认关闭与无上游调用、未授权、结果完整信封拒绝、cancel/EOF drain。
- L1：新Rust合同及MCP新stdio/schema/精度/拒绝；先精确用例。
- L2：client原Transport/HTTP/golden/contracts、MCP原stdio/错误/config消费者，
  两target strict、架构/正式文档，实际新读取Client/MCP到daemon路径。真实
  进程测试须显式绑定实际Cargo程序，不能用模拟Transport冒充daemon E2E。
- L3/N：完整生命周期公共批次稳定后workspace/production/全SDK/配置矩阵；
  原生双架构/性能/物理介质/安全仍待适用认证，不因读取接线重复原完整链。
- 同固定工具链/feature/profile暖target、jobs2/incremental0、持久TMPDIR及8 GiB
  guard；记录编译与执行耗时，冻结源码/docs/runner至实际终态。

## 执行计划

1. 先提交本文；再实现Rust/MCP单元与golden、边界测试，不扩展Engine大文件。
2. L1收敛后一次L2直接消费者，按结果失效范围修正，不无理由重跑整链。
3. 更新真实证据、README/用法及需求追踪，稳定批次推送；保留未完成项。
4. 继续Python/TypeScript及其实际客户端E2E，再推进全部生命周期写控制。

实现14dd9ed9、等价style修正14bd148a；20新/44相关共64唯一用例通过，
含实际Rust/MCP到daemon及重启旧token拒绝，两种strict/static/原cross通过。
首次strict失败与源码边界保留，6项精确重测不重复计数，详见
[验证](../RETENTION_CLIENT_MCP_VERIFICATION.md)。未执行全产品L3/N。
