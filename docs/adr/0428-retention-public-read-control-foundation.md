# ADR-0428：Retention公共读取控制面的可传输基础

- 日期：2026-10-09
- 状态：Accepted；760eaf31先设计、00ee277d实现及读取基础L2通过；当时公共接线未交付
- 后续：ADR-0429已交付Engine/HTTP只读接线及真实daemon专项，SDK/MCP仍待完成
- 基线：fc398d4b；关联ADR-0387/0418，完整生命周期目标不变

## 审查与交付顺序

本ADR基线的公共生命周期缺Engine/HTTP/SDK/MCP接线。现有Catalog.page有检查/行数/
编码字节/父内存边界，但continuation是含私有Arc身份的进程内对象，不能
直接作为HTTP跨请求合同。get会复制包含最大64KiB配置的完整记录，不适合
公共get/health。目录历史常驻父预算、Ready恢复及耐久写控制仍未全部完成，
不能为先开放端点而忽略这些写入口前提。

完整交付依赖顺序：本步逻辑元数据/安全可传输续页 → control DTO、Engine
只读操作、严格数据库级鉴权、受治理HTTP wire → Rust/Python sync+async/
TypeScript/MCP及真实进程E2E → 常驻历史预算与WAL前原子准备 → 全部登记/
构建/激活/回滚/追平/校验/失败管理及回收控制。当前步不替代后续，也不
把只有新工具或私有测试称为完整公开控制面。

## 模块与合同

1. 将生命周期enum和紧凑generation metadata下沉retention-api；Catalog
   保留原位置re-export，字段顺序和snake_case字节不变。逻辑层不依赖
   Catalog、分页算法或runtime。Catalog的From-record映射仍在Catalog。
2. 增加allocation-free metadata(generation)和单锁read_status：返回Copy
   元数据/summary/active identity，无provider config、路径、摘要、payload
   扫描、catch-up或hash。使用原try_read，锁忙稳定背压，不在getter做I/O。
3. 逻辑层提供固定字段可序列化continuation DTO。包含wire version=1、
   目录epoch、revision、exclusive examined generation、原state filter和MAC。
   deny-unknown-fields，固定数组长度，紧凑JSON上界512B；这不是存储format
   版本，不增加1.2/1.3兼容路径。传输层后续必须在解析前执行此输入上界。
4. Catalog保留原Arc身份和原游标算法，另持有固定48B进程内signer，不改变
   持久Catalog/WAL记录。epoch与key由独立随机UUID产生，key不输出/不Debug。
   BLAKE3 keyed MAC使用域分离及显式固定宽度规范字段，比较使用该库常时
   Hash相等；不自创密码算法，不将MAC错误伪装为新起点。
5. export只接受本Catalog的当前游标；resume先校验版本/epoch/MAC/非零after，
   再在原try_read核对revision及实际检查位置，构造原私有游标。续页仍经
   原page验证filter/revision/Arc和工作/内存/期限，不绕过任一边界。未知、
   篡改、其他实例及重启后旧续页均拒绝，目录变化明确要求重新分页。
6. 游标不是授权凭据，MAC只保护分页语义。不得据它取得Retention权限，
   不持久化MAC key，不在续页隐式恢复旧历史视图。客户端不得因此认为
   尚未读取的页经过scrub。既有reclamation cursor和ABI/持久规范字节不变。

## 本步验证卡

- L1：规范JSON/golden类型归属、序列化往返、筛选空页推进、所有字段及
  MAC逐位篡改、其他目录/重建目录拒绝、move/失败转换保持、成功转换失效、
  锁忙/过期/0额度零消费与释放、u64最大值及512B上界、无配置泄漏。
- L2：retention-api/Catalog模块，实际Engine Catalog replay/backup/failed
  discard/reclamation及分页债务消费者；原并发/期限/样本不改变。受影响
  strict、architecture新增逻辑边界、formal及原ARM64 cross。
- 不重复上一轮governor/WAL；本步没有实际HTTP/SDK/MCP端点，不伪造E2E
  成绩。完整公共调用链在实际接线后执行对应E2E，稳定批次另验L3/N。
- 使用原Rust1.98.1/GCC/musl、jobs2、持久TMPDIR/8GiB守护；冻结source、
  actual Cargo executable及原命令，编译和执行wall分开。文件各≤3000行。

MAC提供语义完整性，不证明保密或权限认证；随机初始化沿用项目UUID熵源。
原1ms/Retired间歇性失败、历史父预算、公开全生命周期、双原生/物理HDD/
性能/长稳及完整生产认证仍开放，execution_ready=false。

## 实际执行和下一依赖

00ee277d受测实际handle7049于01:36:37 UTC终态0；新增14、相关94项通过，
1项子进程入口ignored不单独计覆盖。两种strict/static/原cross通过，未跑
HTTP/SDK/MCP或完整产品链。源码、实际程序和gzip归档终态复核通过，见
[读取基础验证](../RETENTION_READ_FOUNDATION_VERIFICATION.md)。

下一步是独立control DTO/Engine read操作、专属追加权限及system scope、
鉴权先于查询解析、父费用覆盖序列化body及其最后owner，再接Python sync/
async、TypeScript、Rust与MCP默认关闭管理工具的公开调用链。传输层必须
在解析continuation前限制512B；TypeScript复用既有整数精度拒绝合同，不能
把u64隐式截断。只有实际接线和授权/真实进程E2E通过后才更新公共控制状态。
