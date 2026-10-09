# Retention公共读取接口验证

- 日期：2026-10-09
- 先行计划/设计：ADR-0429，f094bd75
- 产品实现：548432da；真实进程用例04e12c74，仅夹具URL修正27791a6c
- 状态：Engine/HTTP读取专项及真实daemon E2E通过；完整客户端/生命周期未完成

## 实现

独立retention-control-api提供严格、算法中立的list/get/health DTO，拥有
rows供SDK读取、借用rows供Engine序列化，未引入物理依赖。HTTP和Engine
调度各独立小模块；追加Action bit27为retention.read，已有bit和legacy
24位保持不变。真实principal必须具备能力及system scope，先于query/path
解析，普通角色、legacy owner、tenant owner均无权读取全局目录。

公共续页复用0428固定DTO，scoped MAC附加域分离的subject/policy/context
摘要；旧unscoped MAC规范及reclamation cursor不变，跨scope不能切换到
内部路径。每次都重新授权；无重启兼容或第二份持久任务/存储真相。
raw query和continuation在对应解析前限额，共享父费用覆盖URL decode、
页面、固定token解析及最终body。共通wire-json精确计数/固定slice写入
原语同时用于既有query wire及新control，原query指标/错误/owner合同保持。
ResourceBudget新增只收紧deadline的方法，不补回工作/I/O或延长旧期限。

health的Catalog与runtime分别try_read并返回固定数据，不声称跨锁原子性。
无文件打开、恢复、追平、scrub或hash；runtime_generation只表示安装句柄。
页继续持有原Catalog reservation，Bytes复制/Database销毁均不能提前退费。

## 实际执行及保留的失败

所有证据位于本分支target/verification，源码/docs/runner冻结直到具体
handle终态，再复核摘要。Cargo JSON绑定成功构建中的实际唯一程序及其
filenames；保留完整日志、inventory、命令、环境和程序SHA。gzip -1 -n
归档经解压SHA复核，未重复保存大型原始Engine程序副本。

1. `adr-0429.read-l1.KXUELhf8`，548432da，实际handle39696，02:00:03
   ～02:01:29 UTC终态0。组件编译64秒级；25新增通过。各组行为wall：
   Engine5项0.82秒、HTTP7项0.95秒，其余组低于日志0.01秒精度。
2. `adr-0429.read-l2.3eWcv9ra`，04e12c74，handle73718，02:04:11 UTC
   终态101：新进程夹具误用未启用的reqwest query helper，只有编译失败，
   无测试通过。27791a6c改用已有percent编码，不变更产品/依赖feature。
3. `adr-0429.read-l2-fixed.WKVv267M`，27791a6c，handle16518，02:06:34
   UTC终态101：编译成功（test33.59秒/dev daemon27.82秒），真实进程测试
   在本机bind遭沙箱PermissionDenied，尚未执行daemon产品行为。此失败
   保留，不当作功能通过，不延长任何产品期限。
4. 获准本机回环测试后，`adr-0429.read-l2-local.ewXbR0Cu`复用上述同源码
   程序和已验证归档，不重建/重启整链。实际handle34404从02:12:40至
   02:14:33 UTC终态0：真实daemon1及相关107通过；两种strict/static/cross
   通过。最后源码、runner、原程序及归档SHA复核通过，随后才更新文档。

548432da→27791a6c只增加/修正进程测试；产品及25项原新增用例未变化，
因此L2没有重复L1新25。Catalog L2排除两项刚验证的scoped新测试；不同
源码的证据明确分开，不拼成全产品完整链。首次两项失败及旧组合失败保留。

| 覆盖 | 实际通过数及边界 |
|---|---|
| 新common deadline | 1：只收紧、不续期、不补额度 |
| 新control DTO | 3：defaults/硬限额/严格字段、deadline、借用/拥有rows和u64极值 |
| 新scoped MAC及Catalog页 | 2：身份域分离、scope改变、内部路径拒绝与失效 |
| 新通用wire | 5：完整字节界、最后owner、父竞争拒绝重试、deadline、两遍漂移/错误退款 |
| 新Engine read | 5：原累计预算、system校验、主体/policy/context/revision、内存拒绝、零I/O与busy |
| 新runtime observation | 2：opening≠installed、失败/fence及busy/poison拒绝 |
| 新HTTP合同 | 7：普通角色/tenant拒绝且鉴权先解析、分页/get/health、空筛选推进、严格长度/字段、scope变化及body最后owner |
| 新真实daemon HTTP | 1：真实WAL目录重放、3代跨页、metadata/health、scope先path、正常TERM/wait及重启后409旧token |
| 原common预算及共享账户 | 5 |
| 原Catalog（包括0428） | 62，排除本轮两新项 |
| 原Engine Catalog消费者 | 13，3.73秒，含实际重放/备份/Failed/分页基础 |
| 原query wire及static keys | 7+9 |
| 原直接HTTP消费者 | 11：鉴权/协议/约束、query/page内存与精确字节、只读副本 |

本轮26新增+107相关=133个唯一用例通过。进程用例在普通inventory为ignored，
本次显式--ignored --exact执行后才计通过；其他ignored未计覆盖。真实
daemon已执行公共路径，但不是生产profile、SDK/MCP或完整生命周期E2E。

all-feature strict24.48秒、no-default strict14.79秒；格式/架构/正式文档
通过，固定原ARM64 cross约36秒通过。新增control合同纳入依赖方向门禁，
HTTP新Action纳入handler鉴权门禁；不把编译成功计作原生ARM64测试。

### 源码与实际程序

L1 SHA：common `707707d376cfa84bce47f236af2c43e98b942f5ac306a90994132ef0f7105db2`；
control `f5a2621e51a4e60e676de894b78562406a5bbf841975856cc8e3d42938e97572`；
Catalog `ce0a097f710421bd8cbf7b1f2f9e2ebdd353c1eef80657f60ab159d5f9bf4325`；
Engine `b6fe440d2937f74d47437618666eaed725929962e032ca67636b3eb02c937efd`。

L2复用common/Catalog相同SHA；新增进程测试Engine程序为
`a8c9f396dd27b0a018c8329f4d8e63f33376bf68021d95e85c493ac5b0426ea3`，
实际daemon为`cd6fdfd04c6cd70730201207ff5b7cf43830760086826608d3aa39de45f47c21`。
完整路径及归档映射保存在各artifacts.sha256/archives.sha256/restored记录。

## 环境与未完成项

固定Rust1.98.1、GCC/usr/local/gcc-14.2.0及原musl builder，jobs2/incremental0；
持久ext4 TMPDIR及8GiB守护不变，最低可用9,951,801,344 bytes；Virtual Disk
不作物理HDD速度证明。没有云服务器测试。Engine1488行；新模块均不超过
3000行；用户主线.gitignore原SHA保持
`0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e`。

后续明确交付Rust/Python sync+async/TypeScript、共享endpoint/fixture清单、
MCP默认关闭管理工具及实际客户端/daemon调用；本次SDK/MCP未执行，不能
引用旧业务SDK E2E替代新的Retention读取接口。随后继续全部生命周期写
控制、历史常驻预算/Ready恢复及取消后持久回收计量。未跑workspace L3、
production、多配置矩阵、性能N、原生ARM64、物理HDD、fuzz/安全长稳；
原1ms/Retired间歇性根因仍开放。未合入主线，execution_ready=false，完整
原始目标不变。具体用法见[公共读取](RETENTION_PUBLIC_READ.md)。
