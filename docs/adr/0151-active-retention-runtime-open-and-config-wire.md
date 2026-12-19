# ADR-0151：Active Retention运行时装载与规范配置线格式

- 状态：Implemented（物理HDD与原生ARM64性能认证仍为发布门禁）
- 日期：2026-09-14
- 关联：ADR-0144、ADR-0146～0150

## 问题

耐久Retention Catalog已经能恢复代际生命周期，但`provider_config`仍是无类型字节。运行时若直接把它交给实现，会产生
四类风险：同一语义存在多种字节表示而破坏摘要身份、未知字段被静默忽略、宿主整数宽度影响解码，以及在确认codec和
资源上限前就触发HDD随机读。Catalog为Active也只表示代际被认证，不表示本进程已经重新打开制品并把delta连续追到
当前耐久head。

## 决策

### 1. 版本化规范配置

Paged Retention定义独立的`version + config`信封，当前版本为1，最大64 KiB。所有嵌套配置都拒绝未知字段；解码顺序为：

1. 在解析前检查非空和最大字节数；
2. 严格解析信封并检查版本；
3. 执行全部结构、身份、范围和资源上限验证；
4. 使用同一编码器重新编码，要求与输入逐字节相同。

因此空白、字段重排、重复/未知字段、非规范数字和尾随内容均失败关闭。线格式只使用显式十进制整数和命名枚举，不写入
`usize`的本机二进制表示、字节序、指针或结构体布局；x86-64与ARM64必须得到相同字节和BLAKE3摘要。扩展codec仍由
`PageCodecKey(id, version)`寻址，配置解析不把算法白名单固化；runtime在任何artifact I/O前向可扩展codec registry完成
能力和会话内存准入。

### 2. 制品身份

Retention制品固定使用逻辑artifact namespace `retention`，key为该namespace与Catalog descriptor中的generation；
Catalog binding中的manifest digest是唯一可打开版本。打开后必须交叉核对manifest key、provider、format、descriptor
digest、config digest、base watermark、文件集合、逐文件长度/摘要和FullArtifact scrub报告。不能通过目录扫描选择“最新”
文件，也不能接受仅header CRC通过的代际。

### 3. 两阶段装载与原子安装

运行态与耐久Catalog分离，状态至少包含`Unavailable / Opening / Active / Fenced`及可观察的稳定原因。启动或切换流程为：

1. 在锁外读取固定Catalog Active快照和固定durable head；
2. 规范解码配置并完成codec、内存、I/O与候选字节预算；
3. 按manifest digest打开只读range snapshot并完成全制品顺序验证；
4. 从Catalog authority binding重放耐久记录，构造连续delta到固定head，核对source digest和delta lineage；
5. 把activation/rollback自身作为允许为空的最后一个delta batch；
6. CAS复核Catalog Active和durable head未变化后，一次性安装`Arc` overlay。

任何步骤失败都不得暴露半打开provider或推进Catalog watermark。若固定head在构造期间变化，本次结果丢弃并有界重试；
不能证明连续性时保持Unavailable并走精确权威路径。安装后的普通commit先耐久化，再由before/after authority投影生成一个
delta batch并原子替换overlay；WAL成功后若运行态更新失败，数据库进入Fenced并要求重开，绝不继续返回陈旧Retention结果。

### 4. HDD数据路径与硬件加速

启动验证优先按manifest文件顺序和递增offset读取，复用有界hash buffer、页/节点CRC以及跨页coalescing，避免为每页发起
随机I/O。查询只读必要B+tree路径并合并相邻data page读取；cache、readahead及并发深度必须纳入共享资源预算。

CRC和压缩算法继续通过共通runtime选择经过验证的硬件路径：x86-64和ARM64可分别使用其可用SIMD实现，但必须有完全等价
的标量fallback、相同线格式与损坏判定。io_uring、Direct I/O和更大队列深度仅在真实物理HDD冷/热缓存A/B、尾延迟、CPU、
写放大、断电恢复以及两架构结果证明收益后才能成为默认；tmpfs结果不得作为门禁证据。未认证平台默认使用可移植的
pread/顺序读路径。

### 5. 模块边界

- `provider/config.rs`：纯配置验证与版本化规范线格式；
- `runtime/open.rs`：Catalog快照、artifact定位、预算和两阶段打开；
- `runtime/catch_up.rs`：authority重放、连续delta与lineage证明；
- `runtime/state.rs`：状态机、CAS安装和fence；
- Engine仅编排durable commit与runtime通知，不承载provider细节。

各生产文件保持在3,000行以内，目标接近单一职责的小模块；共通CRC、codec、artifact store、资源治理和durable visitor不得
复制到Retention专用模块。

## 验收

1. 合法配置规范往返且有稳定golden bytes/digest；未知、重排、超限、无效身份和尾随输入失败；
2. codec不存在或内存不足在artifact首次读取前失败；
3. manifest/config/descriptor/authority任一摘要漂移均不能安装；
4. base到固定head的每个commit（含空delta）连续，重启、checkpoint和backup restore结果一致；
5. 安装CAS竞争、I/O故障、短读、CRC/压缩损坏和WAL后runtime故障均有失败关闭测试；
6. `${PERSISTENT_DIR}`上的真实持久介质基准报告吞吐、p50/p95/p99、读放大、CPU和内存峰值，不使用`/tmp`认证；
7. x86-64原生与ARM64原生/受控仿真执行线格式golden、codec/CRC、恢复与E2E硬门禁；
8. strict Clippy、生产构建、fault、E2E、正式文档和文件行数门禁全部通过。

## 不采用

- 不使用非规范JSON、ABI结构体转储或宿主字节序作为耐久配置；
- 不因Catalog状态为Active就跳过本进程的artifact和delta证明；
- 不在持有全局Engine写锁时执行全制品HDD scrub；
- 不把SIMD、io_uring或Direct I/O存在本身当作性能收益证明；
- 不以tmpfs、单次均值或只有x86-64的结果宣称HDD生产性能完成。

## 实现说明

实现按模块边界拆分为`engine/retention_runtime/{config,open,state}.rs`与独立的
`engine/projection_sync.rs`。启动恢复从耐久Catalog克隆固定Active记录和head，在Engine状态锁外完成
配置准入、精确Manifest打开、全制品scrub、连续authority catch-up及二次Catalog/head复核；成功后一次安装
overlay。`PagedRetentionOverlayProvider::open_with_report`同时返回scrub收据，避免安装阶段为交叉证明再扫一遍
八文件。

所有六类Engine耐久写入口在统一WAL与权威Storage发布后，先完成既有索引同步，再释放Engine状态锁并调用
共通Retention同步协调器。普通提交只在已安装代际与Catalog身份完全一致且watermark恰为`commit-1`时投影和
应用；激活/回滚触发完整两阶段重开。已耐久提交后的任何投影、内存、序号或I/O错误都会fence runtime并关闭
数据库写就绪，不能继续发布陈旧Retention结果。启动时无Active代际不触发artifact I/O；无法打开的派生代际
保持Unavailable并保留精确权威读取，只有新的激活/回滚才重试重开。

实现与证据边界见[Active Retention运行时验证记录](../RETENTION_RUNTIME_VERIFICATION.md)。
