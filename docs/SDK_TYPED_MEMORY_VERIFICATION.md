# Python/TypeScript Memory 响应合同验证

- 日期：2026-10-07
- 设计：[ADR-0385](adr/0385-sdk-typed-memory-responses.md)，先行提交737e64ac
- 实现：75badab1；真实服务夹具修正2d358879、44fae97d
- 状态：Partial；独立分支已实现，未合入主线；本记录不关闭整个SDK或产品生产认证

## 已实现

Python同步/异步及TypeScript共用既有HTTP合同，十一项Memory helper直接返回类型化响应：
upsert/list/search/reap/delete、普通/reviewed feedback写入、feedback get/search、
consolidate及proof读取。五类mutation正确返回ManagedWriteResponse，不误当成MemoryRecord。
四类feedback target具有判别联合类型；Memory derivation、查询trace、TTL收据/游标、
安全上下文digest及consolidation proof均可直接读取。

Python frozen dataclass/tuple与TypeScript readonly/frozen对象提供明确字段；完整raw保留未知字段。
content/raw的任意JSON载荷不承诺深层不可变。通用wire模块由GraphRAG与Memory复用，业务解析
无网络、推理或重试。必需/nullable/明确可省略字段分开处理，拒绝未知枚举、错型、bool计数、
Python u64/i64/u32越界及JavaScript不安全整数；错误不打印输入值。Digest解析不是独立密码认证。
新模型/解析/共通校验/测试均小于3000行；其他领域的完整typed接口继续开放。

## 绑定当前源码的检查

44fae97d的脚本、source/dirty/文件摘要、mount/capacity及阶段终态存于分支
`target/verification/adr-0385/persistent-sdk.dE3fpq/`。dirty仅原有未归属`:memory:.ses`。
Rust1.98.1、原GCC14.2.0；Python3.11.13、Node22.14.0。

- resource-api原9项单元及新增1项共享golden往返通过。三个语言使用同一响应样例，Rust逐种
  反序列化和重新序列化对拍；这证明wire合同，不冒充全部业务语义或真实服务执行。
- Python lint/严格mypy、53项测试通过；无服务环境的live项1项跳过，另行执行不与跳过混算。
- TypeScript ESLint/strict compile通过；逐文件TAP实际15项通过、live项1项跳过。
  `node --test`父runner仅报告5个文件组，不能记作5个或额外15个不同业务场景。
- 两SDK从同一committed git archive源码快照构建；Python wheel/sdist和npm tarball双构建字节
  对拍、成员allowlist及离线安装/import通过；npm零生产依赖audit通过。产物未发布到包仓。
- 全workspace/all-target/all-feature严格Clippy、固定GCC ARM64交叉、格式、架构/工具链及正式
  文档检查通过。交叉不是原生ARM64；本机版本也不替代最低Python3.10/Node20运行时认证。

## 真实服务与保留的失败

最初75badab1的dev服务被沙箱拒绝监听，SDK请求尚未执行；取得本地loopback许可后复核，
Memory/feedback/proof已越过解析，但新TTL夹具digest编码不足8字符，被400正确拒绝。
原记录在`tmpfs-sdk-75badab1/`归档；最初编译/SDK包与功能临时文件使用tmpfs，非介质证据。

随后持久卷从0恢复可用空间；本轮没有删除共享缓存，也没有修改8 GiB保护线。
2d358879在`persistent-sdk.sDz9i1/`修正digest后真实服务仍失败：用Episodic Memory期待TTL回收，
而ADR-0103/0351明确只调度Working Memory。该失败和数据库目录保留。
44fae97d按原业务规则改为Working Memory、未来5秒expiry、2秒创建请求期限和10秒单调等待上限；
仍要求reaped=1、commit绑定和同key重放，未降低断言、修改服务端时钟或扩大生产期限。

44fae97d的最终功能链于2026-10-06 23:37:35 UTC退出0：Python sync/async真实服务1项通过
（5.38秒），TypeScript真实服务1项通过（约5.37秒）；Python同步与TypeScript各覆盖十一项Memory
helper，Python异步另验feedback/search/proof读回，不冒充全部异步方法的真实服务矩阵。两种语言的
Working TTL回收1条、同key重放、版本化删除和巩固证明通过。优雅停止后公开verify返回
valid=true、transaction_count=22、commit_seq=22，未把跳过项记作通过。

数据库路径为本记录目录下`service/data`，mount记录确认`${TEST_BLOCK_DEVICE}`持久ext4；编译、包构建
和源码快照位于独立tmpfs。脚本结尾沿用了旧`DEV/TMPFS`提示，该标签不准确，保留原日志；
实际介质以脚本data-dir和mount证据为准。服务使用dev-profile，不是production优化构建。
实际产物来自成功Cargo JSON并记录SHA256：
`e04a1f9dd6ccfa934b0982adb4effad890a89f4b27b14f8cb671d4e10b6ff40a`。
测试名虽保留`live production service contract`，本轮并未使用production profile；名称不作证据。
这些时间包含等待TTL到期，不能用作性能数字。共享持久ext4也不等于独占机械HDD认证。

## 未关闭

- 当前分支全部workspace测试、production全目标构建、五SDK/C ABI/MCP完整组合重验；
- 除GraphRAG/Memory以外的typed response、全部管理helper、typed request、制品SBOM/签名；
- 原生双架构、物理HDD/吞吐/尾延迟/RSS、真实模型严格配对、故障/长稳和独立安全门禁。

持久盘空间恢复只表示可重新准入，不等于已重跑真实模型实验；既有容量拒绝记录不回写。
全产品`execution_ready=false`，不从本切片通过推断全部生产级完成。
