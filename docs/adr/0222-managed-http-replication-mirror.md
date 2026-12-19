# ADR-0222：受管 HTTP 复制镜像与耐久游标

- 状态：Implemented；物理HDD与双原生架构证据仍由既有发布门禁跟踪
- 日期：2026-09-17
- 关联：ADR-0210、0212、0216、0217、0221

## 问题

严格 HTTP 客户端、可恢复逐页下载和本地不可变 package spool 已经存在，但还缺少可直接部署的镜像进程。若运维脚本自行保存
`after_commit_seq`，则崩溃、并发执行、来源替换或 term 漂移可能造成回退、跳包或错误来源混入。若每次启动都扫描并完整重验全部
spool，则恢复时间和 HDD 读放大会随保留历史线性增长。

镜像层不得复制 HTTP header、codec、CRC、record coverage、payload BLAKE3、ledger 或原子 package 发布语义，也不得把网络成功误认为
副本已安装。它的职责仅是把一个经过认证的远端连续链安全、可恢复地物化为本地 spool。

## 决策

新增独立 `replication-mirror` crate 和生产命令 `cognivium-replication-mirror`。crate 组合 `replication-http` 与
`replication-local`，拥有以下边界：

1. spool 根保存带 canonical BLAKE3 的 `MIRROR.json`，绑定规范化 HTTPS origin、lineage、source、term、seed base、当前 head、
   last package digest、可得时的 seed digest及单调 revision；不保存 bearer token。
2. 第一次运行必须给出 bootstrap head。远端 status 与 next manifest共同建立该 head 的摘要锚；若已经追平则使用 status 的
   last digest。后续启动只允许同一 origin、身份、term和seed base，且远端不得落后或在同一 head 上给出不同摘要。
3. 每个 manifest 在下载前由耐久游标执行 source/term/seed、`head + 1`和 previous digest准入；下载继续复用严格 HTTP 页响应校验和
   本地 resumable writer。包完成不可变发布后才原子替换游标并 sync spool 根。
4. 若崩溃发生在 package 发布之后、游标替换之前，旧游标仍请求同一包；本地 writer会完整验证已发布内容并幂等完成，然后推进游标。
   正常成功路径不为了游标再次扫描 payload；该顺序保证性能，同时让不确定发布只在恢复路径支付强重验成本。
5. `MIRROR-LOCK`在整个 session 生命周期持有，拒绝同一 spool 的第二个镜像进程。游标临时文件只允许固定名称、regular file、
   no-follow打开；写入执行 create-new、file sync、atomic replace和directory sync。任何不确定的 replace结果要求进程重开。

## 资源、时间与运行合同

一次同步必须配置非零 package、page、encoded bytes及decoded bytes预算；预算在开始一个包之前按完整 manifest准入，不下载半个超预算包。
manifest、单包payload、下载暂存总量、codec memory、设备capacity reserve、连接超时和请求超时继续由下层硬限制。

命令提供：

- `sync`：执行一个有界追赶周期并输出一行版本化 JSON 回执；达到来源 head、预算边界或 package上限即正常返回。
- `run`：循环执行相同有界周期；追平后按固定poll interval等待，retryable传输错误使用有上限指数退避，非retryable协议、身份、磁盘或状态错误立即失败。
  SIGINT/SIGTERM只在可恢复边界取消；未完成页由现有ledger语义处理。

凭据只能来自绝对、非symlink regular token file，读取上限16 KiB，允许一个结尾换行但禁止其他控制字节。默认只接受HTTPS；明文HTTP仅能由
显式开关用于loopback测试。路径必须是绝对UTF-8，spool必须位于持久文件系统；功能测试可在仓库所在`${PERSISTENT_DIR}`工作区运行，但不得据此声称
物理HDD性能结论。

## 回执与可观测性

每个成功周期输出一行JSON，包含schema版本、operation、origin（无凭据）、起止head、远端head、package/record/page、encoded/decoded bytes、
是否追平以及停止原因。失败信息不得包含token或业务payload。常驻模式的每个周期独立输出，便于日志采集和lag告警。

## 验证顺序

1. 状态机单测覆盖来源/term/seed/commit/digest漂移、重复和推进。
2. 耐久控制测试覆盖重开、冲突、锁竞争、摘要篡改及游标单调性。
3. 真实socket进程E2E覆盖来源导出、独立CLI下载、重复运行零包、后续新包追赶和本地spool强验证。
4. 全workspace测试、strict Clippy、production build、正式文档及3,000行架构门禁。
5. x86-64/ARM64原生互换和物理HDD性能仍由既有硬门禁验收；本功能不自行启用压缩、额外SIMD、Direct I/O或`io_uring`。

## 实现证据

`replication-mirror`已按本决策组合严格客户端、本地可恢复sink和耐久镜像控制；`cognivium-replication-mirror`已提供`sync`/`run`、凭据文件、
整包资源上限、周期deadline、轮询与有限指数退避。游标控制测试覆盖身份/seed/摘要链、持久推进、单写者竞争和摘要篡改；真实服务与独立CLI进程E2E在
仓库所在`${PERSISTENT_DIR}`持久工作区完成首次package、重复零传输、来源新增package后的继续推进，并对两个spool package执行完整强校验。

全workspace/all-feature测试、workspace/all-target/all-feature strict Clippy、全workspace/all-target/all-feature production构建、正式文档和3,000行架构门禁均通过。
本机不是合格的双原生物理HDD环境，故没有生成新的性能认证报告，也不改变压缩、SIMD、Direct I/O或`io_uring`默认决策。

## 不采用

- 不由CLI解析page、计算CRC或写package目录；
- 不把远端当前head直接覆盖本地游标；
- 不在来源身份或term改变时自动重新bootstrap；
- 不在正常每包完成后做第二次全payload HDD读取；
- 不将spool追平表述为受管副本CURRENT已切换或具备自动failover。
