# WAL v2 校验头与旧格式切换验证

状态：ADR-0055 本轮实现、正确性门禁与成本记录已完成；全产品仍为 Production Preview。

设计先行提交 `120e662`；实现 `e03fadb`；完整首帧故障覆盖及性能源码绑定干净提交 `5fe39ac499bd51a066296ab4678a16d516c92368`。这不是对全部需求或真实 HDD 的生产认证。

## 模块与兼容契约

frame 独立拆为 header/version、decoder、vectored/fault writer；Manifest 声明段版本，decoder 先验证完整头 CRC，再使用长度。header 的 sequence、Manifest coverage/帧数和 Engine payload ordinal 逐层核对，sealed CRC/BLAKE3 仍为单遍读取。共通 CRC 内核保留 x86-64/ARM64 的运行时调度和 portable authority；28 字节短头不保证每次实际使用向量指令，最终成本以实测为准。

新建使用 Manifest/frame v2。合法 v1 open 和幂等重放不升级，首次新业务提交先复用原子轮转发布 v2 Manifest/current。旧 sealed 保留，非空旧 current 封为 v1，空 current 不新增 descriptor。升级错误/unwind 同样隔离 live writer，重开按持久旧/新 Manifest 恢复，孤儿不覆盖。CLI 公开已有三个元数据预算，指标显示两类版本和旧 sealed 数。

完整 v1 头后不完整 payload/marker 返回非重试 `WAL_LEGACY_TAIL_AMBIGUOUS`，不猜测截断。已切换库不能交给旧 writer 原地降级；只能停止后恢复升级前验证备份。FORMAT/CURRENT、业务 record、Base/Run/索引格式不变。

## 正确性与故障门禁

- 独立 bitwise IEEE 和固定 v2 字节 oracle；完整头 256 bit 翻转、长度伪装、0/最大序号、错序/重复/错段、空/64 KiB/64 MiB、短读/Interrupted/未对齐以及合法尾部 every-byte。
- 26 种非法 Manifest，v1 缺省字段、未知/缺失/不匹配版本、sealed 尺寸/coverage，open/inspect 错误后 WAL namespace 逐字节不变。
- 九种旧 sealed/current 布局；13 升级点 × 两类 Error/unwind × 三种布局，连同模拟旧 Manifest 分支检查头、旧文件和孤儿跳号；所有原追加/轮转/初始化/恢复故障测试保留。
- 升级成功后的首次 v2 业务帧另覆盖全部 10 个追加位置 × Error/unwind × 空/非空旧 current，共 40 个组合；保留旧前缀、已发布 v2 边界和完整/部分帧的重开语义。
- 独立进程新增 26 个升级 exit、26 个旧 namespace 分支及 20 个首次 v2 追加 exit；保留原 39 exit、13 旧 Manifest 与 12 组真实 HTTP、进程内核锁门禁。进程 exit 不是硬件断电。
- 固定旧业务 payload 经独立 v1 编码，Raw/adaptive × Off/On × 空/非空 current 验证两种 CLI CRC、历史、原键和备份重开；实际旧提交 `3bc7c7e4275966c463da8f0452c25e3284d5ea40` 的默认 writer 须先通过旧夹具，再拒绝 v2 空/部分/完整 current，WAL 不变。
- 两个原生 quality、audit 和双向多段 v2 WAL/v5 Base 备份为最终提交硬门禁，不以模拟或交叉编译替代。

最终默认 workspace 重跑为 **379 passed / 0 failed / 15 opt-in ignored**，日志为持久目录 `CogniviumDB-verify-tmp/wal-v2-default-final-r1.log`。WAL 单元为 23 passed + 1 ignored；原有非 `wal_` 名称的两项轮转/损坏测试仍由完整套件执行。`wal-v2-verify-r1.log` 保存完整 `scripts/verify.sh` 的零退出、六组 E2E/六组 source-pressure E2E、默认/全部 feature clippy、production 构建、架构/正式文档/默认注入排除、五项 WAL 进程和真实旧 writer 门禁。该脚本先执行的默认套件为 377 项，随后补充的统计与首帧测试已完整重跑至 379；脚本累计 439 次通过含重复过滤测试，不是 439 个独立测试。没有跳过长耗时存储矩阵或降低断言。

源码 `5fe39ac` 的[原生 CI 运行](https://github.com/doiito/CogniviumDB/actions/runs/34435810853)五项均成功：quality-arm64、quality-x86-64、audit、portable-arm64-to-x86-64、portable-x86-64-to-arm64；两种原生架构均实际构建固定旧 writer 并通过拒绝测试。数据归档提交仍触发相同五项门禁，不能把不同 SHA 的通过状态混用。

## 性能边界

新 header 每帧多 12 字节，一次额外 28 字节 IEEE CRC，不增加每笔 sync_data、额外 payload 副本或 sealed 全文件扫描。Raw/Off/positioned I/O 默认保持不变；不因理论收益启用 io_uring/Direct I/O。

独立 header CPU 消融使用实际 header 函数和同 CRC 策略的旧 header 构造，安全语义不同，不能称字节相同 A/B。磁盘基准 schema v2 对照相同 v2 字节三写/实际 vectored strict 追加，另测 v2 轮转、v1 切换、恢复同步 open、只读 verify；30 样本，正确性检查在计时外，保留配对区间、进程读写与源码状态。历史 v1 报告不重写。

持久 Virtual Disk/ROTA=1 不能证明真实物理 HDD；热 OS cache、共享宿主、进程 I/O 不能冒充冷盘、独占设备、物理写放大。真实 HDD/ARM64 性能、默认 64 MiB 大量段、ENOSPC/延迟写回/断电、并发 P99、备份发布耐久性、WAL GC、全进程恢复预算和长期债务仍独立待验。

## 2026-09-10 实测与原始数据

两项测试在本轮本地 I/O 测试全部结束后先后运行，使用普通宿主执行路径、上述干净源码和 production profile；测试 harness 为 unwind，部署二进制为 abort。CRC auto 报告 `x86_pclmulqdq`，磁盘路径为 `/dev/sdd1` 的 ext4 `/dev-data`，不在 `/tmp`。宿主未独占，也未清空 OS cache 或改变设备设置。CPU 测试耗时 0.99 s；磁盘基准耗时 680.35 s，不能把整个基准时长或沙箱内正确性测试时长当作产品延迟。

[原始数据索引](performance-reports/2026-09-10-wal-v2/index.json)保留全部环境、样本和配对区间。I/O 原报告共 5,212 行，按 case 无损拆分为七个 JSON，每个至多 859 行；重组后已与原报告做结构化全字段等价核验。原 I/O 报告 SHA-256 为 `67829ec3d43d3d28b67ce971117184807d22f6a7089c908a003901b4340bbcfc`。[CPU 原报告](performance-reports/2026-09-10-wal-v2/header-cpu.json)逐字节保存，SHA-256 为 `4c0f6bea4f43cf5ea33b6079b173b370afe04b86be9c030fec62f4890fee77ff`。

### 头构造 CPU 安全成本

每个样本构造 4,096 个头，初始化/内核自检在计时外；以下为批次分位数按构造数摊销的 ns，不是逐请求延迟分布。正数表示变慢，配对区间为均值相对变化的 bootstrap 95% 区间。

| payload | v1 / v2 摊销 P50（ns） | 相对均值变化 [95% 区间] |
|---|---:|---:|
| 0 B | 4.44 / 15.99 | +276.00% [+268.37%, +284.52%] |
| 128 B | 5.83 / 17.48 | +200.53% [+195.88%, +206.11%] |
| 4 KiB | 52.71 / 58.62 | +12.04% [+10.71%, +13.64%] |
| 64 KiB | 804.74 / 809.01 | +0.65% [+0.41%, +0.88%] |

新增安全语义有明确 CPU 成本，尤其短 payload 的相对增幅高；不能把这些结果描述成 CRC 算法提速。当前不增加另一个私有 SIMD 内核，也不关闭头校验换取微基准数字。原生 ARM64 的功能通过不等于已有受控 ARM64 成本对照。

### 同 v2 字节严格追加

每样本 16 笔追加、每笔一次 sync_data，共 30 对；交替执行三写基线/实际 vectored writer，完整字节与恢复 oracle 在计时外核验。基线不含 writer 的容量/健康准入。以下均为 **16 笔批次** 的 ms，不是单笔事务 P95。

| payload | 三写 P50 / P95 | vectored P50 / P95 | 相对均值变化 [95% 区间] |
|---|---:|---:|---:|
| 128 B | 318.203 / 738.087 | 316.617 / 749.690 | +7.27% [-6.15%, +23.05%] |
| 4 KiB | 2921.809 / 4499.131 | 3016.246 / 3784.557 | -0.21% [-4.89%, +4.98%] |
| 64 KiB | 3422.944 / 6206.039 | 3580.519 / 6014.079 | +8.85% [-1.46%, +20.32%] |

三个区间均跨零，**没有证明追加延迟改善**；不能挑较低 P95 或只看 P50 宣称 HDD 提速。每组实际 vectored `syscw` 合计 480，三写分别为 1440/1441/1440；正常每批 WAL 写调用为 16 对 48。4 KiB 基线多一次进程级写，测试 harness 在长运行中也会输出日志，不能把进程计数全归因于 WAL。`syscr` 各为 120，含读取 `/proc/self/io` 的观察成本，均不包括 fsync 次数或设备请求数。

30 样本的进程 write_bytes：128 B 两侧均 1,966,080；4 KiB 基线/新路径为 3,936,256/3,932,160；64 KiB 两侧均 33,423,360。read_bytes 分别为 0/0、8192/28672、4096/0。这里没有显示物理写放大改善，计数也不是设备级 I/O 账本。

### 维护与重开分项

每个样本仅一个 64 KiB 或 1 MiB sealed payload 和一个 4 KiB current payload；单位 ms，均为 P50 / P95。legacy 切换只测非空旧 current。不同 case 依次执行，环境等待明显变化，不按大小或格式作因果排名。

| 操作 / sealed payload | 切换或轮转 + 新追加 | 恢复同步 open | 只读 WAL verify |
|---|---:|---:|---:|
| v2 轮转 / 64 KiB | 784.780 / 2194.715 | 179.001 / 773.412 | 0.104 / 0.132 |
| v1 切换 / 64 KiB | 751.008 / 1872.331 | 154.654 / 1124.316 | 0.086 / 0.136 |
| v2 轮转 / 1 MiB | 139.062 / 927.206 | 6.615 / 422.200 | 0.381 / 0.749 |
| v1 切换 / 1 MiB | 48.667 / 149.744 | 1.718 / 8.409 | 0.360 / 0.737 |

open 和 verify 的耐久契约不同，不是可互换的 A/B，也不是全 Engine 恢复 RTO。open/verify 的进程 read_bytes 全为零，明确是热 OS cache。每组轮转/切换合计 write_bytes=368,640，只有 v2/64 KiB 组观察到 read_bytes=159,744，其余为零。完整分位数、调用计数、每次进程字节均保留在 case 文件；30 样本的 P99 只是最大观测值，不能认证生产尾延迟。

结论：本轮实现解决完整头长度损坏的误截断风险，并验证同字节 vectored 写减少调用；增加头校验的 CPU 成本已量化。当前没有足够证据改变 Raw/Off/positioned I/O 默认或启用 io_uring/Direct I/O。真实介质冷读、维护干扰、受控双架构性能和长期有界债务继续作为独立硬门禁。
