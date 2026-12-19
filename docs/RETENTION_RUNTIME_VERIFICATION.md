# Active Retention运行时验证记录

日期：2026-09-14。设计：[ADR-0151](adr/0151-active-retention-runtime-open-and-config-wire.md)。

## 已实现合同

- `PagedRetentionProviderConfig`使用最大64 KiB、版本1的规范线格式；全部嵌套对象拒绝未知字段，解码后必须
  逐字节重编码相等。固定golden BLAKE3为
  `ed62220e38a2e15ca9b677818b622a7759c6e7367a20f230a5c796ae14715e48`。
- artifact首次I/O前完成descriptor、provider、format、四表身份、codec registry、打开/操作内存峰值、候选、
  I/O与deadline准入。制品仅按`retention/generation + Catalog manifest digest`打开，不扫描目录猜测最新版本。
- runtime打开复用一个共享父内存账户，顺序FullArtifact scrub一次并取得收据，再从发布authority binding逐提交
  重放至固定durable head；source digest、空提交、delta lineage和最终watermark必须全部一致。
- 安装采用`Unavailable / Opening / Active / Fenced`状态机。候选在锁外构建，安装前二次核对Catalog Active与
  durable head；相同记录/head复用同一`Arc`且不再次读取artifact。
- 六类耐久写入口均在WAL和权威Storage发布后调用共通同步协调器。已安装代际只接受恰好下一提交；用固定
  before/after authority投影Put/Delete后原子替换delta root。激活或回滚完成完整重开，旧句柄不会冒充新代际。
- WAL成功后的同步错误不可回滚，因此runtime进入`Fenced`且数据库写就绪关闭，要求重开；无效句柄不会进入
  查询路径。启动时派生代际损坏保持`Unavailable`并保留精确权威读取，不在每个普通提交上反复执行全盘重开。
- `/metrics`暴露phase、generation、durable head、opening attempt、稳定错误码、scrub页/字节与catch-up提交/
  mutation计数。

完整`./scripts/verify.sh --production`在持久`${PERSISTENT_DIR}`测试根退出码为0：workspace format/Clippy/tests、
locked production build、Rust/Go/Java 8 SDK、C ABI与sanitizer、发布/WAL/备份/恢复故障注入、旧writer兼容，
以及Raw/Zstandard/LZ4 × auto/portable CRC服务E2E均通过。专项测试还以真实八文件generation覆盖在线激活、
空提交catch-up、Artifact新增delta、查询、同head句柄复用、关闭重开与结果一致性；无效Active代际覆盖
WAL成功后的fence、写就绪关闭和重开后精确权威路径继续可用。

## HDD、CRC、压缩与SIMD边界

Retention八文件沿用HDD profile的小校验页与大读取extent分离：tree按lower-bound读取必要路径，data相邻页在
页数和字节硬上限内合并为一次range read；FullArtifact scrub按固定文件及递增offset顺序读取。页头、encoded
payload和decoded payload使用共通CRC-32/ISO-HDLC，文件与Manifest再由BLAKE3绑定。Raw页不重复遍历相同
payload；压缩页必须先验encoded CRC、长度和膨胀上限，再解压并验证decoded CRC。

压缩通过版本化共通registry提供Raw、LZ4-fast与Zstandard-level1，codec session内存属于同一父预算。CRC的
`auto`模式在x86-64可选择已自检的PCLMUL硬件内核，并始终保留portable slicing-by-8；持久字节和损坏判定不因
架构或内核变化。ARM64必须通过相同golden、portable/hardware差分、损坏、恢复和E2E门禁后才能认证。

本次没有新增手写SIMD、`io_uring`或Direct I/O。现有持久测试根位于仓库所在`${PERSISTENT_DIR}`文件系统而非`/tmp`，
但当前设备是虚拟旋转盘标识且缓存未受控，不能作为物理HDD延迟或吞吐认证。只有指定独占物理HDD上的cold/warm、
队列深度、前台与维护混合、p50/p95/p99、CPU、RSS/cgroup、逻辑与物理I/O及x86-64/ARM64同条件消融均通过
ADR门槛，才允许改变Raw、buffered positioned read或队列深度默认值。

## 自动验证

- Retention runtime专项覆盖：无Active零artifact I/O、未知扩展codec在I/O前拒绝、配置算术/容量/deadline
  边界、真实八文件LZ4 generation发布、一次全scrub、空提交catch-up、同head句柄复用、耐久Catalog激活、
  在线Artifact mutation、overlay查询、关闭重开及再次查询。
- Catalog专项覆盖无效已认证代际在激活WAL成功后进入`Fenced`、写入就绪关闭，并在重开后由精确权威路径继续；
  checkpoint tail、rollback、reclaim、backup与restore事件仍保持一致。
- `retention-paged` Provider测试覆盖CRC/codec损坏、range合并、base+delta覆盖和scrub收据复用。
- strict Clippy、workspace测试、生产构建、故障注入、服务E2E、SDK/C ABI、正式文档、架构依赖和3,000行文件门禁
  由`./scripts/verify.sh --production`统一执行。

## 尚未关闭的产品门禁

原子Artifact保留worker、管理API、legal-hold/备份lease约束下的物理擦除、24小时/7天/30天长期债务、真实
CMR/SMR HDD故障与性能矩阵、原生ARM64生产测试及跨架构双向artifact/backup仍未完成。因此本记录证明Active
runtime正确性闭环，不声明整个自动保留产品或物理HDD生产认证已经完成。
