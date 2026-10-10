# ADR-0464：Rust SDK及显式MCP保留代际规划与终态

- 日期：2026-10-11；状态：Rust SDK/MCP单元实施并通过专项L1/L2，完整产品未验收
- 基线：f288fd27；完整方案及原生产硬门禁不缩减

## 计划、模块及影响

先冻结本设计，再证明旧SDK缺少公共入口及旧MCP不能注册三工具，随后实施。
本单元完成Rust SDK/MCP三个HTTP入口的直接消费者。Python/TypeScript/Go/Java
接线、独立catch-up、原paged慢尾根因及全部稳定L3/N继续开放。
不改变原生存储、WAL、规划、物理锁、HTTP权限或期限算法。

SDK新增retention_reclamation及plan/terminal子模块，共用原API DTO；Endpoint
固定路径、POST必需body，plan无key，两写必需key。Client提供默认及
with_options版本，复用有界单次transport，不缓存、自动分页、排序/去重、
按Eligible取子集、猜CAS、改grace或换key重试。原写合同的规范key/trace校验
抽为共享纯函数，旧写复用。所有源文件<3000行。

## SDK精确合同与预算

请求先原DTO.validate，再校验continuation结构或规范key，拒绝零/无序/超限
集合、零CAS、无效grace、未知/重复token字段、非空state/version/after错误。
token仍是完整opaque JSON字符串；只做有界结构校验/编码，不假装验证MAC。
输入token<=512字节；分页返回token必须保持目录epoch/revision及冻结head，
递增after并覆盖返回最后generation。请求/响应operation与grace必须相同。
响应examined/rows在请求帽内且examined>=rows.len，generation严格递增并
超过输入after。Retired需有效retired_at，age不足只能GracePending；兼容
且满足grace只能Eligible/Busy，非目标生命周期只能IncompatibleLifecycle。
Failed不能GracePending。SDK不把Busy/Eligible升级为租约或payload健康证明。

规划transport响应帽=min(client cap,request.maximum_output_bytes)，终态为
min(client cap,8192)，在JSON解析前执行，错误也受相同有界transport帽。
不更改通用错误解析，不声称错误具有独立4096 SDK帽。client输入帽、超时、
不允许approval、plan拒绝任何key继续复用通用validate_options。
transport timeout不重写body业务deadline，不自动继续/取消已派发工作。

终态严格解码receipt+必需physical_progress；完整operation/generations精确
匹配请求、state=Reclaimed、非零commit及规范trace。fresh必须Some实际进展，
replay必须null。checked_add(quarantined,pending)不得溢出或超过集合长度；
Retired全部有绑定，和必须等于集合长度，Failed可无绑定而小于长度；
quarantined=0时bytes=0。不凭设备IO帽约束隔离字节（不是本次传输量）。
不把pending误报删除完成，不将重放当新物理观察。提交后错误仍用原key确认。

## MCP易用性、精度及安全

新增默认关闭工具cognivium_retention_reclamation_plan、
cognivium_retention_reclaim、cognivium_retention_discard_failed；ALL_TOOLS
19→22，DEFAULT_TOOLS五项不变，未启用请求在transport前拒绝。
独立dispatch/schema/adapter模块，复用严格JSON framing、预算、取消/EOF、
脱敏错误及整个CallToolResult输出帽，不另写旁路。
外层request必需，终态另需idempotency_key；所有对象closed schema，
operation显式，limits仅允许收紧。规划read-only/non-destructive，终态
destructive/idempotent，只在原key语义下幂等；工具说明明确管理权限、建议
非租约、原key恢复、不隐式purge。调用者不能传tenant/provider/path等能力。

u64请求generations/CAS/grace/资源量用规范非零十进制字符串，运行时拒绝
JSON number、前导零、符号、空白、溢出；页/扫描/输出帽/deadline为有界整数。
返回revision/head/grace、row generation/retired_at/artifact_bytes、receipt
generations/commit、physical进展均转精确十进制字符串，nullable保持null；
examined是有界integer。continuation输出编码完整opaque字符串，输入原样
转SDK，不能将嵌套u64暴露为可损失精度的JSON number。转换只已知字段，
原严格DTO拒绝多余字段，framing在Value归一化前拒绝转义重复键。

## 验证卡及失效范围

L1：旧公共Rust入口编译缺失及MCP显式注册缺失反例。精确u64/frozen分页/
默认与自定timeout、不变业务deadline、三固定路径和key；所有请求反例
零网络；畸形/缺失/重复/未知/不匹配成功、进展算术和null语义、响应帽与
更小client帽；超时/409/503/恢复错误单次且原分类/脱敏。
MCP默认关闭/显式开启、closed输入输出schema/annotations、全部精度转换、
opaque token、非规范参数、原key/错误/输出帽、原严格raw framing。

L2：两个受影响crate全部tests/strict及普通features检查；共享key/trace的
旧SDK写/switch直接消费者包含在crate全测内。root只增加process E2E夹具，
原ARM64 cross/架构/正式文档/格式静态门禁。新增一个source-bound普通
daemon+MCP+SDK组合case，closed process inventory19→20（不等于全20执行）；
实际新case及原SDK/MCP write/switch/scrub和HTTP terminal五条关联链。
覆盖规划分页、两个终态fresh/原key跨客户端重放、TERM恢复、旧token冲突、
默认关闭/权限/无额外审计与原active不变。稳定L3才跑全20/production/全SDK。

保留既有失败及原证据，不重复未改原生/HTTP全矩阵，不以mock/cross/ignored
冒充真实服务/ARM64 native。沿用Rust1.98.1、GCC14.2.0/原交叉链、jobs2、
incremental0、ext4 TMPDIR/8GiB保护，冻结候选及runner至具体handle终态。
不改产品期限/预算/并发/样本，无专门清盘，无云测试，无物理HDD认证冒称。

## 收敛记录

首轮54bb8380的L1因三个路径字面量额外.into()产生E0283，08cd0a17移除
多余转换后SDK12/MCP8/tool19及两crate strict通过。L2前7个旧client合同
通过，6项旧HTTP因沙箱loopback EPERM拒绝；同一08cd0a17/原程序在获准
本机沙箱外精确重测6项全部通过（handle46741），不涉及云。
准备真实E2E时静态复核发现新夹具用manage-only credential读取health；
仅改为独立read-key，不扩大管理身份权限。生产/两个crate与runner均未改，
复用原L1及已通过的13个旧client合同，只续未执行client targets、MCP完整
及root编译/静态/真实关联进程。该夹具发现不是未执行E2E的运行失败。

c02c5be2剩余SDK/MCP/default/root编译/原cross/static均通过，首次新普通
E2E运行到TERM后两条并发重放：第一个null receipt断言失败，daemon保留
503日志。原terminal在重放前仍try_lock_commit，竞争明确映射
RETENTION_WRITE_BUSY；原oracle错误地要求两个并发写都成功。修夹具合同：
保留原两个并发请求，仅接受原逻辑成功或明确可重试RETENTION_WRITE_BUSY，
至少一项成功；之后显式逐项原键/原请求确认两份完整收据和null物理观察。
不去掉并发、不自动重试、不改生产锁/期限/帽，增加而非减少确认调用。
只改cfg(test)和本记录，复用不变两crate/普通产品成功证据，重编译root
测试并续新失败case及原未执行四链。旧失败程序/终态和源码归档保留。

最终1179c2c1冻结验收去重161不同合同通过（22新/139相关），含真实普通
产品新生命周期和旧关联四链；strict/default/原cross/static通过。
soft skip1及ignored1不计，closed process inventory现20，全20留稳定L3。
见[使用指南](../RETENTION_RECLAMATION_CLIENT.md)及
[验证记录](../RETENTION_RECLAMATION_CLIENT_VERIFICATION.md)。其他四语言、
独立catch-up、历史慢尾与全部N继续，不将局部交付称全产品生产就绪。
