# 有界恢复：验证与性能记录

日期：2026-09-10。状态：Partial；不是完整产品或真实 HDD 性能认证。设计见 [ADR-0057](adr/0057-bounded-recovery-proof-and-streamed-replay.md)。

## 实现与边界

设计先提交 `a21b4c2`，主体实现 `d58fcf5`；成本探针完善于 `189ba68`。第一次实测发现延迟回归后，先在 `b2e7bee` 设计分项实验、`be3951b` 测量，再由 `2d2b56e` 记录选择，最终实现为 `0d8c222bd9efaf7e7471ea1d734fd5f523c38659`。

- 共通 `OrdinalProofTable` 按 1-based 连续序号分页保存 32-byte BLAKE3 与核对标记；页不扩容，目录/数据容量受显式预算约束。共通 `DigestWriter` 不保留序列化 payload。
- 第一遍 WAL 完整检查帧、序号与封口摘要，并逐条生成规范化指纹；业务 visitor 失败先于恢复同步及合法尾部截断。保留原 collecting API 兼容，但生产 Engine 启动不再调用全量 collecting 路径。
- checkpoint 用单行批次顺扫，不全量排序、不逐记录做文件点查；核对物理 ID、提交序号、type/schema、规范化内容及唯一性，最终计数证明覆盖完整持久前缀 D。
- 第二遍 WAL 重放前逐条匹配首遍指纹；只向 storage 发布 D 之后的记录。启动统计保留容量、条数、扫描遍数及规范化字节数，证明表随后释放。
- 规范化序列化采用固定 8 KiB 缓冲，显式检查 flush。`verify` 流式构建语义校验状态，拒绝实际 WAL head 退缩或运行中新出现的不完整尾部。

没有修改持久格式、CRC 多项式、压缩默认值或 I/O 后端。当前仍完整保留 WAL 1..H；此临时指纹表不是持久恢复 anchor，也不是裁剪许可。不能以局部最大 Base 水位删除 WAL。

默认证明预算 64 MiB，范围 64 byte..1 GiB，CLI/env 及运维处置见[运维手册](OPERATIONS.md)。每条 33 byte，另有页目录/容量余量；在本次 x64 环境默认空表目录为 11,928 byte，首个 4,096 条页容量为 135,168 byte。因此小库也有固定开销，不能声称任意规模都少占内存。8 KiB 缓冲另计。业务 State、历史、索引、单帧/解码展开、storage 缓存及 allocator/OS cache 不在此配额内；全进程内存硬门禁仍未完成。

## 正确性和集成门禁

最终源码 `0d8c222` 在 `/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp` 完成 `./scripts/verify.sh`，退出码 0：

- 默认 workspace/all-targets：408 passed、0 failed、19 ignored。ignored 为显式性能或外部环境测试，不解释成已执行；本次三次性能探针另行实际运行成功。
- 默认与全特性 Clippy、格式、production 构建、源文件 3,000 行上限、依赖方向/安全核心及正式文档门禁通过。恢复编排、测试、性能探针和 WAL adapter 独立分文件。
- 新增恢复专项覆盖空库/纯 WAL/checkpoint+tail、多段、Raw/adaptive、字典序与逆序、覆盖缺失/重复、物理元数据/内容错误、预算失败保留尾部、重试、幂等和版本查询；跨缓冲边界及 Unicode/转义的摘要与整字节 oracle 对拍。
- WAL visitor 的错误/unwind 先于恢复 sync/截断；已有 storage/WAL 发布、sticky fence、真实 HTTP 和独立进程退出矩阵继续通过。进程退出不是物理断电模拟。
- 实际固定旧 writer `3bc7c7e` 的 v2 降级拒绝门禁通过：空、部分及完整 current 均在修改前拒绝。v1/混合格式恢复、authority migration 与历史由相应夹具/功能测试覆盖，不把降级拒绝测试冒充全部旧数据升级认证。
- 六组 E2E 和六组 source-pressure E2E 通过，覆盖 auto/portable CRC、Raw/adaptive、极小缓存、分区过滤、多段 WAL、非均匀范围 checkpoint、备份、重开、历史/幂等及查询/索引功能。

首轮沙箱运行的 HTTP 监听被 EPERM 拒绝；该轮 `publication_process` 为 1 passed/1 failed，不能算通过。获准在沙箱外重跑后完整通过，随后对缓冲后的最终候选再次完整重跑通过。没有改用 `/tmp`，也没有删除失败记录。

完整日志保留于上述测试目录：`recovery-stream-verify-r1.log`（权限失败）、`recovery-stream-verify-r2.log`（未缓冲候选全通过）、`recovery-stream-verify-r3.log`（最终全通过）。最终日志 SHA-256：`23b0ad788d5bf78fe94a37fee78adfa10a0282832dca56900d15d0a262225bb3`。

## 性能方法与介质限制

所有探针使用 production profile、干净源码。最终样本绑定 `0d8c222`，初次样本绑定 `189ba68`，哈希分项绑定 `be3951b`。性能运行前已等待本轮完整验证及构建结束；主机不独占，不进行共享主机的全局 cache eviction。

介质为 `/dev/sdd1` 的 ext4，型号显示 Virtual Disk、ROTA=1。OS cache 为热态；不是已确认的真实 HDD，更不是冷缓存、超缓存规模、受限 cgroup 或 ARM64 实测。

恢复核心探针在同一已打开 storage 上，以 256 个 4 KiB Resource、完整 checkpoint 做 30 对交替顺序 A/B。旧路径在测试中复现 collecting WAL、checkpoint 全量排序、payload map、State 构建流程，复用相同底层 reader；双方执行相同 migration 检查。该组件不含 storage 打开的深度校验与实际索引构建，也不是旧版完整二进制的启动 A/B。新路径保留新增物理身份/覆盖校验，不降低正确性条件以对齐耗时。

完整 Engine 探针另加入一条耐久、未 checkpoint 的提交，H=257、D=256，Raw/adaptive 各 30 次 open 和 verify。完整 open 包含锁、WAL 恢复屏障、storage 深度校验、尾部物化、State/索引构建；每次在计时外检查资源结果及原幂等键。该组没有旧版完整 Engine 对照，不能从组件结果推出完整启动的因果提速。

### 序列化哈希分项

同一 4,862-byte 规范化记录，每样本 256 次，30 对；包含每次 BufWriter 分配、序列化、flush 和 BLAKE3，完整摘要/字节数一致。纯 CPU 驻留实验，不计磁盘读取。

| 缓冲 | direct P50 µs/次 | buffered P50 µs/次 | 平均相对变化及 95% 配对区间 |
|---|---:|---:|---|
| 4 KiB | 5.615 | 4.198 | -25.1% [-25.9%, -24.0%] |
| 8 KiB | 5.631 | 3.023 | -45.8% [-46.4%, -45.0%] |
| 64 KiB | 5.688 | 3.047 | -46.2% [-46.7%, -45.8%] |

据此选择 8 KiB；8/64 KiB 的行是独立窗口，不能把两者直接当成配对差异。这是哈希分项收益，不是 CRC、解压或完整恢复提速。

### 恢复核心成本

单位 ms；“平均变化”为每对 new/old−1 的均值，2,000 次配对 bootstrap 区间；正数表示更慢。

| 窗口/策略 | 旧 P50 / P95 | 新 P50 / P95 | 平均变化及 95% 区间 |
|---|---:|---:|---|
| 初次 direct / Raw | 20.135 / 41.357 | 26.829 / 47.036 | +52.1% [+27.2%, +77.4%] |
| 初次 direct / adaptive | 9.029 / 14.961 | 14.625 / 20.312 | +57.4% [+45.7%, +68.9%] |
| 最终 buffered / Raw | 21.951 / 44.781 | 20.325 / 71.007 | +29.1% [+5.9%, +60.5%] |
| 最终 buffered / adaptive | 8.984 / 22.759 | 12.646 / 25.102 | +40.3% [+24.3%, +57.0%] |

最终 Raw 的 P50 较小，但 P95 退化；不能只引用 P50 宣称更快。初次和最终是不同窗口，不能把 52%→29% 写成配对的恢复提速结论。当前算法仍需第二遍 WAL 读取/解码，以及规范化指纹核对，总体恢复核心存在明确成本。

两轮两种策略均观测：旧 canonical payload Vec 容量合计 2,244,256 byte，新证明表 147,096 byte；最终另加 8,192-byte 缓冲，为 155,288 byte，较旧对照结构约少 93.1%。旧数字只计 payload Vec capacity，不含 WAL/记录 Vec、map 节点或 State；新数字也不是进程 RSS。该比较证明指定结构的有界容量，不证明全进程峰值下降同样比例。

每种策略 30 次组件测量的进程 syscr 合计由 1,710 增至 3,120，即每次 57→104；syscw 均为 0，read_bytes/write_bytes 均为 0。前者包含观察 `/proc/self/io` 的读取，且不计 fsync；后者符合热缓存条件，不能解释成无磁盘持久化成本或设备请求数。组件规范化哈希输入 3,718,044 byte，最终完整 open 为 3,727,742 byte。

### 最终完整 Engine 成本

| 策略 | open P50 / P95 ms | verify P50 / P95 ms |
|---|---:|---:|
| Raw | 76.087 / 258.409 | 9.027 / 18.456 |
| adaptive | 24.911 / 87.634 | 6.140 / 12.691 |

两策略是独立窗口及各自生成的数据，不是压缩策略的配对因果实验。没有前台并发、冷随机查询、 populated 全文/ANN/图索引、超缓存数据或远端恢复，不能据此认证 RTO、并发 P99 或 HDD 最大可持续摄取。

## 原始数据、CI 与后续门禁

三份完整原始报告按有序 case 无损拆分到 [归档索引](performance-reports/2026-09-10-recovery/index.json)，每文件不超过 3,000 行。索引保留完整 header、原始文件 SHA-256 和 case 顺序；重组 JSON 与测试目录中的完整报告逐项 deep-equal 验证通过。初次回归和全部样本均保留，不只保存摘要或较好结果。

代码候选 `0d8c222` 的 [CI run 34453134493](https://github.com/doiito/CogniviumDB/actions/runs/34453134493) 中，quality-x86-64、quality-arm64、audit 均为 failure 且 steps=0；三个 check-run 的 annotation 独立确认账号付款/消费额度限制，任务未启动，双向备份矩阵 skipped。更早 `d58fcf5` 的 [run 34450328556](https://github.com/doiito/CogniviumDB/actions/runs/34450328556) 原因相同。未修改账号付费设置或削弱 workflow；本地成功不替代双原生及双向互换门禁，额度恢复后须对最终提交重新完整运行。

仍未完成：全进程/构建内存治理、WAL 持久恢复 anchor 与保留/回收策略、真实 HDD 冷热/超缓存及 ARM64 性能、硬件写回/断电故障、设备 QoS、并发尾延迟与 24h/7d/30d soak，以及需求矩阵中的其他 Partial/Missing 功能。后续恢复性能设计应评估首遍暂存状态与经验证的尾部定位，减少重复前缀扫描；必须先定义持久前缀读取、文件身份及错误发布边界，不能直接跳读或删除日志。本轮不构成生产级最终验收。
