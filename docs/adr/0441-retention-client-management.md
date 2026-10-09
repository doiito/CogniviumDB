# ADR-0441：Retention SDK与MCP显式管理写

- 日期2026-10-09；基线1a363dbe；状态：Rust SDK/MCP单元专项验收；其余语言继续实施
- 完整原始生产目标不变；承接已验收的HTTP register/build/fail

## 计划与交付

五网络SDK均须typed register/build/fail、精确u64、有限请求/响应、显式幂等键、
原收据重放和独立失败进展。按共同合同推进：先Rust Client与Rust MCP实际
链路，再Python sync/async与TypeScript，再Go/Java；各单元立即L2，最后
稳定生命周期组合L3/N。不是只做Rust就完成所有SDK，也不取消剩余生命周期。
本单元先用真实MCP stdio协议证明旧Server没有新工具，再实施Rust与MCP。
实际实施与未关闭门禁见[专项验证](../RETENTION_MANAGEMENT_CLIENT_VERIFICATION.md)。

## Rust Client合同

新retention_write模块导出原纯DTO及三对方法：register_retention_generation、
build_retention_generation、fail_retention_generation和各自_with_options。
常用方法独立显式key参数；_with_options直接用RequestOptions传同一key/有限
transport timeout，不重复两份key或偷偷覆盖。Endpoint新构造器固定POST、
required body/idempotency、不需approval；generation为非零u64，不接受路径。
请求DTO先validate、key先按原服务端规范检查（trim/control/512B）再网络；
provider options保留RawValue原JSON整数/重复字段，不预知provider实现。
登记最大options65536B加有界provider/deadline/envelope，小于原66048B body帽；
typed helper不先物化任意无界请求。三个操作用4096B HTTP响应帽及原client更
小上限，成功另检查2048B及闭合DTO、非零generation/commit、期望原操作state、
目标generation匹配及有限安全trace。不把当前generation状态代替原收据。

不自动生成key、重试、轮询、建任务或放大已有transport/server timeout。构建
默认业务deadline1小时不等于client默认transport timeout；更早的timeout/断连
是未知结果，显式用同key/同全部请求/同身份恢复，不能擅改请求期限造成冲突。
原ClientError/ServerError不新增破坏性variant，不丢原code/trace/raw_body/details。
ServerError新增retention_build_progress()，只读取一个已知版本详情，长度最多
2048B再闭合类型解析；无详情None，非法详情Protocol，不伪装零或覆盖原错误。

## MCP易用性、精确数与授权

新增cognivium_retention_register/build/fail，全部仅显式allowlist开放，默认工具
不变。只用绑定Client凭据，仍由HTTP校验retention.manage/真正system；不接收
tenant/subject/token/url/provider proof等身份。顶层closed arguments保留
idempotency_key，build/fail另有generation规范非零u64十进制字符串。

register request为provider、options_json及可选deadline_ms；options_json是
1..65536B原JSON对象字符串，保留provider特有精确整数及重复字段直到服务端
严格验证，不经模型/JavaScript浮点或Value重编码。build request缺省{}，八个
资源上限均为可选规范u64十进制字符串，允许external scratch="0"；deadline_ms
保留安全范围整数1..604800000，其他limit由原DTO/服务端验证。fail request为
failure_code及可选deadline_ms。closed schema展示所有字段/默认/边界及重试说明。
成功receipt的generation/commit_seq输出十进制字符串，其他字段保留原类型；
标记readOnly=false/idempotent=true，fail保守destructive=true，不暗示物理删除。
共通decode/decimal/schema工具从read模块抽取复用，不增加另一套数字规则。

Server不提高原30秒默认timeout、300秒配置上限或EOF drain。长期build可在
MCP提前timeout后仍由HTTP原预算约束完成；Agent必须保留原参数并显式重试。
新工具文案必须解释这种不确定结果，不提示换key或把超时当自动Failed。

## 失败进展与完整结果限额

只对build失败解码已知详情，输出retention_build_progress（所有u64十进制
字符串，version=1）及progress_status=observed/unavailable/invalid。保留原
code/retryable和有限trace，message统一脱敏；不透传arbitrary details/raw body。
详情非法保留原错误但显式invalid，不能新建零账本或当作Ready。

原Server错误分支在max_result_bytes之前return，新进展可能突破结果帽。
本次共通错误分支也检查整个CallToolResult（含content/structured副本），
超额沿用既有固定RESULT_TOO_LARGE紧急诊断，不发送大进展/原私密文本。
该固定诊断与既有成功超帽路径相同，可大于极小配置帽，不能宣称所有JSON-RPC
字节严格小于1B等不可能边界；正常成功/错误结果必须受帽，紧急诊断固定有界。
timeout/cancellation/busy诊断也固定有界，不改变原治理/取消/EOF/排队语义。

## 影响与验收卡

负责人主代理；改动client endpoint/write/progress、MCP共享工具/写dispatch/
capability/error结果限额和实际E2E。server原HTTP/Engine/WAL/格式/算法不改。
直接消费者Rust Client/MCP、旧retention reads及stdio/取消/结果限额；五SDK
共享合同供后续语言实现。不以新SDK单元代替原生/HTTP验收或完整生产。

- L1：旧MCP新工具真实未开放反例；三操作固定route/body/key；精确u64最大值；
  options原字节/重复保留；静态非法零/负数/小数/溢出/未知/错误key拒绝零网络；
  原请求/响应帽、严格收据/状态/目标/trace、options timeout不放大；原ServerError
  含合法/无/非法progress、只调用一次，transport未知结果不自动重试。
- MCP默认off/显式启用/schema/权限不扩展；decimal拒绝不规范；原options JSON
  不丢整数/重复；成功Ready/Failed原收据、失败脱敏且进展保真；原结果错误分支
  超帽反例、progress invalid/unavailable、并发/取消/EOF原门禁保留。
- L2：client/MCP相关全组件合同（process性能ignored不当通过）、现有读/传输/
  stdio消费者；实际Rust Client与MCP进程→daemon登记/构建/失败、403、不确定
  原key/TERM重启唯一收据及实际审计。共通错误分支改动故完整MCP组件回归。
  一次strict/default、架构/正式文档/fmt及原ARM64 cross；不默认整个Engine/
  workspace/production/无关语言SDK测试。稳定五SDK/生命周期组合另做L3/N。
- 冻结HEAD/源码/runner，Cargo JSON程序SHA/inventory/命令/终态，编译与执行
  wall分开。Rust1.98.1/GCC14.2.0/原musl、jobs2/8GiB/持久TMPDIR不变；不清盘/
  上云/动main用户.gitignore。cross不当原生ARM64，Virtual Disk不当HDD认证。
