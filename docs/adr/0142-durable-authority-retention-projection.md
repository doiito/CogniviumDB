# ADR-0142：磁盘权威Retention快照投影

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0113～0122、0133～0141

## 问题

ADR-0141已经提供强类型、精确shape的四表external-sort generation入口，但尚未把它连接到Engine的磁盘权威。
现有`AuthorityReadSnapshot`只公开点查和调用方限定数量的集合查询；若用这些接口生成全量保留表，只能按tenant反复
分页或把全部对象收集到内存。Engine的`State` HashMap虽可直接遍历，但它是运行时镜像，不是生产重建authority，
也不能在释放Engine锁后继续拥有稳定snapshot。

底层`SnapshotReader::scan_type_batches`已经能够按类型顺序批读固定snapshot。因此缺少的是Engine域到
`RetentionRecord`的窄适配边界，而不是另一套存储扫描器。

## 决策

### 1. 当前权威快照的流式visitor

`AuthorityReadSnapshot`增加三个对象安全接口：current Resource、immutable Evidence和current Claim的有界批扫描。
每个接口接收deadline与借用visitor，逐条交付已完成身份、schema、commit和区间校验的对象；visitor返回`false`可
提前结束。实现必须：

- 只允许`requested == observed durable head`，历史snapshot不能伪装成current retention base；
- 复用`scan_type_batches`，每批最多256行，不构造全表`Vec`、Map或ID目录；
- 每行前检查deadline，解码错误、存储错误和visitor错误立即失败；
- 不暴露物理key、文件offset、页或Provider布局。

已有点查/有限集合接口保持不变。新visitor不是公开数据库API，而是Engine内部可替换authority port。

### 2. 一次capture、四个强类型source

`engine/retention_projection/`新增磁盘权威适配器。它在Engine锁外只capture一次`head/head` authority capability，先以
epoch-2 coverage获得`{head, source_digest}`，然后由同一个`Arc` pin派生schedule、chunk、evidence、claim四个
`RetentionExternalRecordSource`。四个profile pass和后续四个execution pass始终共享该pin；不能在两阶段重新读取
Engine当前head，也不能分别capture四个snapshot。

返回的bundle同时保留source head/digest和四个精确profiled source。未来Manifest与发布receipt必须绑定这两个
字段；仅比较数字head不足以证明authority内容未漂移。

### 3. 规范投影

- schedule：只投影current且未删除的Artifact。`retention_class`与`retention_until`均无时忽略；旧格式仅有class时
  保持可读但不可调度；仅有deadline、非正deadline或其他持久payload损坏失败。值保存Artifact
  `version/system_from/class/legal_hold`，hold仍进入表而由查询层排除。
- chunk：只投影current且未删除的Chunk，key保存其tenant、父Artifact ID和Chunk ID，值保存Chunk
  `version/system_from`。构建阶段不逐Chunk随机点查父对象；父对象存在性与跨表版本关系由最终FullArtifact验证。
- evidence：只投影带规范`ArtifactEvidenceRef`的immutable Evidence；无绑定的旧Evidence忽略。key保存Evidence
  tenant、历史Artifact ID和Evidence ID，值保存历史Artifact `version/system_from`及Evidence commit。
- claim：current Claim的每个`evidence_id`产生一条posting，值保存Claim `system_from`；只有Verified或Contested
  标记为可随Artifact过期。其他状态仍保留反向依赖，避免物理删除越过审计关系。

重复Evidence ID、重复对象或重复目标key不在适配器中去重，交给ADR-0141的`DuplicatePolicy::Reject`暴露权威损坏。
所有字符串、版本、key/value上限继续由`retention-paged`规范编码器统一验证，不复制第二套长度规则。

### 4. HDD、资源和硬件路径

每个profile/execution pass只保留Storage当前batch、一个域对象和一个`RetentionRecord`。Resource扫描分别服务
schedule与chunk，Evidence和Claim各扫描一次；不为减少一次顺扫而建立全量分流spool。权威读取、外排run、最终
data/tree与locator必须在receipt中分项计量，物理HDD A/B再决定是否值得增加单遍双表分流。

本适配器不自建CRC、压缩、SIMD或I/O后端。Storage页/run/retention页继续调用共通checksum与codec runtime；硬件
dispatch须先以portable oracle自检，x86-64与ARM64输出格式完全相同。`io_uring`、Direct I/O与更大readahead只可
在共通I/O registry中经能力探测、对齐/取消/短读故障矩阵和物理HDD P95/P99证据后启用；未知能力回退buffered
positioned I/O。

## 模块拆分

- `authority/repository.rs`：只定义current typed visitor port；
- `authority/read.rs`：Storage batch scan、deadline、decode与current-head检查；
- `retention_projection/source.rs`：单表域对象到规范record的无状态映射；
- `retention_projection/profile.rs`：一次capture、coverage绑定与固定四表profile顺序；
- `retention_projection/tests.rs`：磁盘权威、内存镜像独立性、错误传播与扩展posting验证。

生产文件目标500～1,500行，3,000行为硬上限。

## 验收

1. 创建Artifact、Chunk、Evidence、Claim后清空Engine内存镜像，四表仍只能从Storage authority完整投影；
2. profile和execution复用同一pin，capture后发生新commit不改变source head、digest或输出；
3. 删除资源、legacy class-only、无Artifact绑定Evidence和全部Claim状态按上述规则处理；
4. 多Evidence Claim展开为多posting，重复目标key由external sort拒绝；
5. deadline、Storage损坏、payload不变量、visitor/sink失败保留稳定错误且不继续扫描；
6. head为0时不伪造generation；最大合法字段、批边界和超过内存总量的数据不发生全表收集；
7. 定向单元/集成测试、全工作区production门禁通过；
8. 原生x86-64/ARM64生成相同四表规范流及八文件并互开、query、scrub后，才能关闭双架构硬门禁；
9. 独占物理HDD报告覆盖cold/warm、1/4/16并发、系统物理I/O、CPU、RSS/cgroup、写放大及P95/P99后，才能
   声称介质性能达标。

## 不采用

- 不从Engine `State` HashMap构建生产retention base；
- 不用每tenant有限查询循环冒充全库snapshot扫描；
- 不在适配器中收集全表、建立Evidence join Map或做逐Chunk随机父对象点查；
- 不把legacy缺少deadline的Artifact自动补成可执行删除计划；
- 不以tmpfs、虚拟盘、warm cache或编译目标支持某ISA作为HDD/SIMD认证。
