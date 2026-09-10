# 有界备份发布、兼容与成本验证

状态：ADR-0056 的实现、本地正确性和两层性能验证完成；最终五项原生 CI 尚未完成，完整产品仍为 Production Preview。

设计先行提交 `0323c55`；主体 `71bdb59`；私有权限与完整 Engine 基准源码为 `1781600bdd117b5233029cf8ea11360a9a3a2f58`。本记录不替代全部需求验收或真实 HDD/RPO/RTO 认证。

## 实现与边界

- 独立 `backup-local` 拆分 model、路径/清单、publisher、verifier、故障与测试；Engine backup 已从 operations.rs 拆出。common exact copy/readback 使用 64 KiB scratch；Manifest 采用 64 KiB 缓冲的有界序列化，避免逐 JSON token 写文件。
- 固定提交锁、连续 WAL、storage maintenance lease 和索引绑定。Base/Run 继续完整结构/覆盖验证并导出 size/BLAKE3；索引导出只装载有界 Manifest 和文件证明，不重新编码或装载整代 payload。复制核对来源、sync_all、目标有界读回；WAL visitor 复用原解析器验证完整头/帧/封口摘要、业务序号和精确 snapshot，不接受未完成尾部作为成功备份。
- 文件和目录按设计顺序同步，包含输出根的父目录；最后才发布并同步完成标记。Unix 目录 0700、数据/Manifest 0600；已有目标拒绝覆盖，失败目录保留。rename 后错误可能已发布，不能把失败当作确定不存在。备份故障不撤销源提交，测试模式的注入 unwind 不污染源锁。
- `verify-backup` 只读检查 v1 Manifest、实际集合、size/BLAKE3，拒绝重复 key、未知字段/版本、非法路径/digest、缺失/额外文件、链接/特殊文件及元数据超限。显式报告 `file-integrity`；根 LOCK 的有界数字/换行例外和空目录规则见运维文档。不打开数据库或执行修复。

64 KiB 是新流式函数的 scratch，不是全进程 RSS。Engine 仍持有现存状态，source 结构检查和 Manifest 仍占预算；旧兼容 reader 的物化行为未全部消除。WAL visitor 每次保留一个至多 64 MiB 的帧及其解析对象，不等于全 Engine 已实现流式恢复。源验证、复制、目标读回和 WAL 检查的多次读取都计入全调用成本；没有宣称全备份只扫描一次。

## 本地正确性与故障证据

源码 `1781600` 的最终 workspace 为 **393 passed / 0 failed / 17 opt-in ignored**，持久日志 `CogniviumDB-verify-tmp/backup-bounded-default-final-r1.log`。完整 `scripts/verify.sh` 零退出，六组 E2E 与六组 source-pressure E2E 通过，包含 production 构建、默认/全部 feature clippy、架构/正式文档、原 WAL/发布/真实旧 writer 门禁。脚本累计 460 次通过包含过滤重复测试，不是 460 个独立测试；其默认阶段在最后权限/基准补充前执行，最终 393 项重跑与独立权限测试补齐该差异。

新增内容包括：有界短读写/Interrupted/WriteZero/错误及 exact EOF oracle；19 类损坏清单/文件、路径前缀交错、预算/溢出、FIFO/symlink和只读不变；16 个发布位置与 6 类第二次出现，共 22 位置 × Error/unwind；Engine 另有 22 个独立 exit 和 16 点 × 两类故障，验证源仍可提交并备份到新路径。exit 不是硬件断电。Raw/adaptive Base、未 checkpoint WAL tail、历史、幂等、CLI auto/portable、源 WAL 损坏拒绝和 artifact 原始 Manifest/文件证明均覆盖。全部 E2E 及原生备份消费者在首次数据库打开前增加只读完整性校验。

归档时额外用实际旧提交 `3bc7c7e4275966c463da8f0452c25e3284d5ea40` 的 writer 生成空库全备份，新 CLI 只读校验得到 snapshot=0、4 文件、186 数据字节且 namespace 不变。其完整原字节固化为 `backup-local/tests/fixtures/legacy-v1.json`；新增独立兼容测试逐文件核对不变，backup-local 全部 **9 项通过**。这九项中八项已包含于上述 393 项，不能重复累加；旧非空 WAL 的历史/幂等兼容仍由原固定业务夹具覆盖。

## 原生 CI 的准确状态

源码 `1781600` 的 [CI 34445908627](https://github.com/doiito/CogniviumDB/actions/runs/34445908627)中，`quality-x86-64`、`quality-arm64`、`audit` 成功。两个跨架构任务都没有执行任何 step：GitHub annotations 明确提示账号付款失败或消费额度不足，分别在启动后 2/5 秒结束，没有可下载的测试日志。

`portable-arm64-to-x86-64` 和 `portable-x86-64-to-arm64` **未通过**；不能用两侧本机自测、模拟器、旧 SHA 或缓存报告替代。已通知操作员处理 Billing & plans，未修改付费设置。归档和兼容夹具提交仍须执行相同门禁；恢复额度后重跑并核对最终 SHA。此处不是全产品 blocker 结论，仍有可独立推进的功能工作。

## 2026-09-10 两层性能实测

两个基准都绑定干净 `1781600`，在所有本轮本地 I/O 功能测试结束后顺序执行，普通宿主执行路径、production profile；测试 harness 为 unwind，部署为 abort。环境为 x86-64、`/dev/sdd1` ext4 `/dev-data`，不是 `/tmp`。Virtual Disk/ROTA=1 不证明真实机械盘，宿主未独占、未清空 OS cache，未采集设备级队列或硬件计数器。组件耗时 134.41 s，完整 Engine 耗时 31.51 s；整个测试时长不是请求延迟。

[原始数据索引](performance-reports/2026-09-10-backup/index.json)保存环境、全部样本、区间及分项进程 I/O。组件原报告 4,127 行，按 case 拆为三个 1,369 行 JSON；Engine 拆为两个 485 行 JSON。两份报告重组后均逐字段等价，无样本删减。原文件 SHA-256：组件 `fde3386dd190e2619fb75802d9d7bb7e7a372154323607b7ba3d59fdaa1a0ded`，Engine `e6878dc2bdcf3d38d239256d9ee3ea5d8cc200f883f3cc2fcc7c8f9f1953661e`。

### 文件复制组件

30 对样本，交替顺序；两侧相同文件字节与每文件一次 sync_all，但基线是内核 copy + 整文件目标 hash，新路径是用户态流式复制/来源证明 + 有界目标读回，复制实现与校验工作不同。只比较组件，不把它作为旧版不完整耐久协议与新版完整备份的等义 A/B。单位 ms，正相对变化表示变慢。

| 文件布局 | 基线 P50 / P95 | 流式 P50 / P95 | 相对均值变化 [95% 配对区间] |
|---|---:|---:|---:|
| 1 × 1 MiB | 33.862 / 56.277 | 36.142 / 47.120 | +2.62% [-6.34%, +12.38%] |
| 16 × 4 KiB | 306.220 / 4476.764 | 319.440 / 9653.800 | +109.00% [-5.64%, +317.65%] |
| 1 × 16 MiB | 137.234 / 181.781 | 143.648 / 173.483 | +1.92% [-3.77%, +7.88%] |

所有区间跨零，没有证明延迟改善。小文件窗口有明显长尾，不能挑较小 P99 或其他窗口样本规避回归风险。新路径消除 1/16 MiB 整文件缓冲，但增加用户态调用：三组基线/流式 syscw 总计分别为 30/480、481/480、30/7680；1 MiB 和 16 MiB 每文件为 1 对 16/256 次写。小文件基线多一次进程写含测试 harness，不能全部归因于备份。两侧主数据 write_bytes 分别约 31,457,280、1,966,080、503,316,480，不显示物理写放大减少。计数包含观察 `/proc/self/io` 的读取，不包括 fsync 次数或设备请求数。

完整 provider（无业务 validator）另测新建 namespace、全部文件与目录屏障和 Manifest 发布，三组 P50/P95 为 82.644/272.767、363.897/17840.490、190.316/261.888 ms；只读文件校验分别为 0.478/0.675、0.244/0.477、4.960/11.745 ms。该校验 read_bytes 为零，是热 cache。不同 case 的顺序窗口不作因果排序；30 样本 P99 只是最大观测值，不认证生产尾延迟。

### 完整 Engine 备份与恢复

每策略 30 样本，128 个 4 KiB Resource、一轮 checkpoint 至 128 和一个未物化更新至 129；每份 15 文件。没有已填充的 FTS/ANN/图 artifact，不代表所有备份负载。全调用包含源证明、复制/读回、目标 WAL 校验和完整发布屏障；无并发写者时覆盖提交锁占用，但未直接测锁等待或维护下前台 P99。全部资源、历史版本和原幂等 key 在计时外验证。

| 场景 | 清单数据字节 | backup P50 / P95 ms | 只读文件校验 P50 / P95 ms | 恢复 open + WAL verify P50 / P95 ms |
|---|---:|---:|---:|---:|
| Raw | 1,866,166 | 356.716 / 461.747 | 0.726 / 1.365 | 83.137 / 140.497 |
| adaptive | 697,796 | 344.058 / 604.538 | 0.433 / 0.699 | 90.667 / 158.937 |

两策略是顺序独立窗口，不是字节相同配对消融；压缩场景体积较小但备份 P95 更高，不能宣称全路径更快或默认启用压缩。30 次 backup 进程 write_bytes 为 56,647,680 / 21,626,880，read_bytes 为 0 / 4096，syscw 为 1290 / 750。恢复计时不包含远程复制、100 GB 数据或介质失效恢复，也不是承诺的 RTO。

结论：本轮补齐物理全备份的有界复制、可消费清单与持久发布契约，并真实量化增加的安全成本。Raw/Off/positioned I/O 默认不变，不据此启用 io_uring/Direct I/O。全局内存治理、无阻塞备份/设备 QoS、增量归档、加密/删除/外部对象证明、真实 HDD 与受控 ARM64 性能、断电/ENOSPC/长期债务及最终 CI 仍需继续完成。
