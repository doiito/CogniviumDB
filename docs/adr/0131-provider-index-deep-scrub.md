# ADR-0131：Provider-neutral 索引深度 scrub 与分页向量全覆盖证明

- 状态：Accepted；通用合同、分页向量、分页全文与Engine接入已实现，其他延迟provider深扫开放
- 日期：2026-09-14
- 关联：ADR-0031、0076、0124～0130

## 问题

普通索引打开和`Index::verify()`验证descriptor、metadata、resident结构与overlay，但VerifiedRange模式
不会读取未命中的冷payload。format 1.1查询能在命中时发现route/data损坏，却尚无管理路径证明当前
generation的directory、全部route节点和全部data页一一对应。`Database::verify()`已完整scrub活动
Base/Run及WAL恢复流，但未覆盖活动index artifact；将全盘扫描塞进普通open又会破坏启动RTO。

深度scrub必须受deadline、logical I/O、device governor和内存边界约束，只读且固定generation；失败
不能修补Manifest、切换generation或返回部分“健康”。接口应provider-neutral，使以后分页全文、ANN
或第三方provider能声明自己的完整性深度，而Engine不按provider名称分支。

## 决策

### 1. 通用合同

`index-api`增加：

~~~rust
IndexIntegrityDepth::{Structural, FullArtifact}

IndexScrubReport {
    depth,
    checked_files,
    checked_entries,
    checked_pages,
    checked_bytes,
}

Index::scrub(&self, budget: &mut ResourceBudget) -> Result<IndexScrubReport>
~~~

默认实现调用`verify()`并返回`Structural`，不谎称读取artifact。具有延迟payload的provider必须覆写并
仅在完整覆盖成功后返回`FullArtifact`。runtime governed wrapper必须转发调用，不能因包装退化深度。
报告所有计数checked累加；budget/deadline错误保留稳定错误码。

`Database::verify()`在commit锁与WAL sync下固定六个活动index handle，对同一个管理budget顺序调用
`scrub`，再执行现有storage和recovery验证。返回报告包含按IndexID稳定排序的scrub结果及总checked
bytes/pages；任一index失败使整个管理verify失败。普通open、readiness和每次写入后的轻量`verify()`
保持不变。

配置增加显式非零的管理scrub I/O上限和timeout；默认上限至少覆盖允许的最大generation集合，但不
使用`u64::MAX`。artifact source仍经过共享device governor。CLI verify可覆写更小上限/timeout；配置
无效必须在创建数据库目录前拒绝。

### 2. directory顺序枚举

分页向量`DirectoryIndex::visit_tenants`按resident root顺序读取每个branch/leaf，逐层校验CRC、范围、
计数和完整TenantID digest，再通过borrowed callback一次返回一个`TenantLocation`。它只保留一个
branch routes和一个leaf payload；跨leaf维持前一个`(digest, tenant)`、data end与route end，证明：

- tenant全序严格递增且总数/record数吻合header；
- data locator从data header末尾开始连续覆盖至file end；
- format 1.1 route locator从route header末尾连续覆盖至route file end；
-每tenant的page/record/route leaf/entry计数非零且checked求和吻合全局metadata。

不建立全tenant map，不按TenantID重复点查目录。

### 3. postorder route全覆盖证明

route tenant段按物理offset从低到高顺序读取。每个节点先读固定prefix，从声明的checked `node_bytes`
读取余部，再执行现有header/payload/restart/entry CRC及边界decoder。scrubber维护有界`SubtreeProof`
栈：

- leaf节点逐项输出`PageFence`，形成包含root locator、node CRC、first/last key、data range、page数和
  leaf数的proof并入栈；
- internal节点的entry必须与栈顶连续若干已完成子树按顺序逐项匹配offset/bytes/CRC/level、node
  entry count及完整key fence；匹配后pop并合成父proof；
- tenant段结束必须只剩一个proof，且与directory root locator、height、leaf_count、entry_count完全
  一致；顺序reader必须恰好停在`route_end`。

postorder后缀归约证明所有物理节点被且只被一个可达父树消费：孤儿节点使栈多于一个，伪造/重复/
跨层child无法匹配。栈上限由最大高度和单node可容纳child数计算并在首次I/O前预留；不建立全节点
hash或缓存payload。

### 4. route与data同步验证

协调器按route leaf输出顺序接收fence，验证跨leaf完整ResourceID严格递增和data offset连续，并把
tenant digest、完整key fence、offset、span、record count及header CRC输入规范化流式绑定摘要。route
tenant段归约完成后，`DataIndex`使用既有顺序extent reader从`data_start`前向扫描到`data_end`，每页
独立验证tenant、span、header CRC、encoded CRC、codec/膨胀上限、decoded CRC、record顺序、first/last
及watermark，并从实际页header生成相同绑定摘要。两份摘要及页数、record数、物理范围必须相等。
scrub visitor计数全部records而不计算向量distance，也不保留全量fence。

该双流摘要不是抽样或弱校验：输入包含route声称且data页重新解码得到的全部定位字段，任一字段差异
都会失败；route节点及data页各自另有CRC/结构校验。相较交替调用routed extent，它使单tenant内先
顺序读完route再顺序读完data，将跨文件切换从每个route leaf/extent一次降为每tenant一次，并把额外
内存从一个data extent的fence集合降为两个hash state和单页header。

每tenant及全局page/record/data bytes必须同时等于directory、data header、route header和metadata。
最后一个data fence必须落在data file end；空generation只允许四个合法空文件并返回FullArtifact零
entry报告。format 1.0没有route，但深度scrub仍顺序验证directory与全部data页，报告FullArtifact。

### 5. 故障、安全与性能边界

scrub固定已打开generation的range file handles；并发activation/reclaim由既有Arc/lease保证旧文件不被
删除。它只读，不更新catalog健康、不自动quarantine；上层可在收到完整失败后按现有策略显式隔离。
visitor、budget、deadline、I/O、codec或corruption任一失败立即终止并不产生成功报告。

读取在每个tenant内按route后data的顺序执行，两个文件内部都严格前向且复用data extent、CRC runtime
dispatch和codec session；不生成全量fence scratch，也不新增unsafe/SIMD。若物理HDD证据显示大量
小tenant的跨文件切换占主导，可增加目录双遍模式，但必须计入额外directory I/O后再决策。
`io_uring`/Direct I/O仍须QD1/2/4及双原生认证，不能因scrub批量接口自动启用。

## 实施顺序

1. 先增加index-api报告/默认合同、runtime转发及合同测试；
2. 实现directory borrowed enumeration和跨leaf覆盖测试；
3. 实现独立`page_route_scrub`的prefix reader、postorder proof栈及损坏矩阵；
4. 实现`vector_scrub`协调route/data双流绑定摘要、format 1.0/1.1和空制品；
5. 接入Engine管理verify、配置/CLI/JSON报告和活动handle稳定去重；
6. 增加publication、restart、backup/restore、打开后篡改、预算/deadline零额外I/O及E2E测试；
7. 执行workspace、strict Clippy、架构/正式文档、production E2E、持久盘和原生双架构门禁。

新代码按index-api、directory、route scrub、vector协调、Engine集成拆分，每文件低于3,000行。

## 验收门禁

1. Structural与FullArtifact不可混淆；governed wrapper保持provider报告和错误原样。
2. 1.1正常/空/多tenant/多层/三codec返回精确files/pages/entries/bytes，且所有reservation归零。
3. directory每层CRC、tenant digest/order/count、locator gap/overlap/overflow均失败。
4. route orphan、重复/循环/跨层child、CRC、entry count/fence/restart/node length及尾随bytes均失败。
5. route fence与data header/tenant/first/last/span/count/CRC任一不一致失败；未命中冷页损坏也能检出。
6. 预算/内存/deadline在对应下一次I/O前失败，不返回部分成功；普通open I/O计数不因scrub实现增加。
7. Engine管理verify覆盖全部活动handle且稳定报告；backup/restore后同样通过，篡改后拒绝。
8. x86-64/ARM64 canonical错误语义一致；全门禁及3,000行限制通过。

## 不采用

- 不把Manifest hash、打开成功或抽样查询当作full scrub；
- 不让普通open/readiness隐式扫描全部index payload；
- 不在Engine按provider ID写死解析格式；
- 不建立全tenant、全node或全page常驻map；
- 不在损坏时自动重写CRC/Manifest、回退旧页或返回部分健康；
- 不用tmpfs、Virtual Disk或warm cache结果宣称物理HDD scrub SLA。
