# Contradiction 关系验证记录

日期：2026-09-15。设计：[ADR-0186](adr/0186-durable-contradiction-relation.md)。

## 结论

持久Contradiction纵向切片已实现。关系Open、reopen和resolution会把关系主行、两个端点目录、必要的
Claim版本、audit、Outbox及幂等响应放入同一管理记录、同一commit和同一storage prepare；WAL durable
前完成CAS、Evidence归属、事实槽、有效时间、状态、行数、字节及内存验证。普通Claim转换不能让仍参与
开放关系的Claim离开Contested；解决一条关系也不会清除同一Claim的其他开放争议。

本结论覆盖代码、持久格式、功能、恢复和共享虚拟持久盘warm消融，不等同于整库生产认证。当前提交的
原生ARM64执行、物理机械盘cold/warm、超内存数据、维护干扰和长稳仍是发布硬门禁。

## 实现与边界

- `engine/contradiction/`按format、validation、transaction、query和独立测试拆分；最大文件低于700行，
  全仓库3,000行门禁通过。
- 稳定关系ID由tenant和无序Claim pair生成；关系主行与两个固定宽端点键使用独立storage type。读取会
  交叉验证物理键、type/schema、commit、tenant、Claim、relation和payload身份。
- endpoint range page同时受1..256 rows、1..16 MiB materialized bytes、1..30,000 ms deadline、父内存
  owner和不可跨范围cursor约束；关系主行按16项分块批量点查，任何错误整页失败。
- `dominant_claim`、`context_dependent`和`false_positive`均有明确resolver合同；policy必须带版本。
- retrieval返回最多100个当前开放的结构化关系并保留旧`conflicts`字符串；verify-answer返回关系ID和
  refuting Claim ID，持久裁决优先于旧启发式。
- HTTP包含open、resolve、exact snapshot get和按Claim分页；Rust、Go、Java 8 SDK提供编码与幂等helper。
  C ABI没有复用保留operation ID，后续增加必须单独冻结ABI。

## 正确性与非功能验证

以下门禁已通过：

```text
cargo test --all-features --lib contradiction_tests                         4 passed
cargo test --all-features --lib authority::migration                        6 passed
cargo test --all-features --test contradiction_e2e                          1 passed
cargo clippy --workspace --all-targets --all-features --offline -- -D warnings
./scripts/check-architecture.sh
./scripts/check-formal-docs.sh
./scripts/check-client-sdk.sh
./scripts/check-client-abi.sh
./scripts/verify.sh
```

覆盖首次Open、幂等、错误Evidence零head推进、多关系共享Claim、三种resolution、关系/Claim CAS、reopen、
非法普通状态转换、分页continuation、历史快照、retrieval、verify-answer、checkpoint、进程重开、备份恢复、
migration event/physical rows和完整HTTP生命周期。SDK门禁含Rust/Go/Java 8 golden、Go race和真实loopback
HTTP合同；ABI门禁确认既有编号与C/C++ consumer未受兼容追加影响。

完整`verify.sh`还通过workspace/all-targets默认测试、production build、publication/WAL/recovery-pack/backup
错误、unwind与独立进程退出矩阵、旧writer兼容门禁、SDK服务E2E，以及Raw、adaptive LZ4、adaptive
Zstandard、portable/auto CRC、小WAL段和blocked Bloom组合的8轮服务E2E。本机只完成x86-64原生身份
自证；同提交ARM64 job仍须由原生runner执行，不能从本段推断为通过。

推送提交`e930f385db29d89c4efc2f6aa2a870c9f8420bd8`触发的
[GitHub Actions run 34979852109](https://github.com/doiito/CogniviumDB/actions/runs/34979852109)中，`audit`、
`quality-x86-64`和`quality-arm64`均为`steps=[]`，check-run注解明确为账户近期付款失败或spending limit
需要提高；跨架构consumer因此skipped。这是外部runner未启动，不是产品测试失败，也不能记作原生门禁
通过。恢复Billing后必须在同一提交上重跑。

关系使用既有page encoded/decoded CRC、强摘要和Raw/LZ4/Zstandard codec。`auto`可在x86-64/ARM64选择
已自检硬件CRC，`portable`保持逐字节等价回退。没有为小JSON行叠加额外CRC，也没有引入未经目标介质
收益证明的手写SIMD、`io_uring`或Direct I/O。

## 持久介质30对消融

原始报告：
[2026-09-15-contradiction-endpoint-persistent-x86_64.json](performance-reports/2026-09-15-contradiction-endpoint-persistent-x86_64.json)。
复现入口为`scripts/bench-contradiction-hdd.sh`；测试和报告路径都拒绝`/tmp`、`/dev/shm`、tmpfs及ramfs，
报告使用`create_new`防止覆盖。

工作量先在真实Engine中创建128条关系，checkpoint并重开；目标Claim度数为1。每一对交替执行并逐次对拍：
全关系type扫描、解码和过滤128行；端点半开范围页后批量点查1条主关系。每种策略30样本：

| 路径 | P50 | P95 | P99 |
|---|---:|---:|---:|
| 全关系域扫描 | 0.746 ms | 0.828 ms | 0.937 ms |
| 端点范围+主行点查 | 0.288 ms | 0.304 ms | 0.306 ms |

端点路径相对wall配对均值为-61.72%，bootstrap 95%区间为-62.47%至-61.11%，30/30集合oracle一致。
每次端点请求的storage receipt为2次source调用、1次metadata读取、1个32 KiB payload页/extent、1次
encoded CRC；实际只物化307 B。两条路径的Linux process physical read/write均为0，说明样本由OS cache
服务；`schedstat`对亚毫秒调用出现0或约4 ms量化，因此CPU相对区间明确为null，没有用伪造的最小值。

介质为`/dev/sdd1` ext4，`lsblk`报告ROTA=1但型号是`Virtual Disk`，宿主不独占且未清cache。因此这些
数据证明访问算法和warm软件放大改善，不证明物理HDD寻道、cold-cache尾延迟或设备吞吐。

## 开放硬门禁

- 在目标x86-64与ARM64原生主机执行同提交全量quality、portable/auto CRC、Raw/LZ4/Zstandard、E2E和
  跨架构备份互换；交叉编译或模拟器不能替代原生结果。
- 在明确型号且独占的物理HDD执行超过page cache的数据集，覆盖cold/warm、Claim度数分布、QD、前台
  ingest/query与checkpoint/backup/compaction干扰、P50/P95/P99、device queue/service、物理字节和soak。
- 若物理报告显示syscall而非寻道/传输占主导，再为异步I/O写后续ADR并实现取消、buffer owner、lease、
  deadline及双架构回退；当前证据不授权改变默认I/O或codec策略。
