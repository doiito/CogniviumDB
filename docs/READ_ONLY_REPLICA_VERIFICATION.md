# 只读副本写栅栏验证记录

日期：2026-09-16
设计：[ADR-0207](adr/0207-read-only-replica-write-fence.md)、[ADR-0208](adr/0208-verified-replica-snapshot-seed.md)、[ADR-0223](adr/0223-online-replica-generation-switch.md)、[ADR-0224](adr/0224-managed-replica-generation-reclamation.md)、[ADR-0225](adr/0225-replica-authenticated-manifest-chain-and-scrub.md)

## 结论

只读副本角色、初始snapshot seed、服务配置、可观测性与本地 E2E 已通过。该结论证明一个从一致物理备份
独立复制并验证的
database generation 可以只读提供服务，且公开提交、checkpoint、索引维护及 HTTP 写入不能推进其 WAL 或
authority head。后续ADR-0223/0224已补充受管根的在线generation切换、跨多代父链验证、请求lease与跨进程安全旧代回收；它仍不证明自动提升、同步 RPO、故障切换或完整高可用。

## 正确性与故障边界

- 空目录以 `ReadOnlyReplica` 打开时，在创建目录项、LOCK 或 WAL 前失败，目录保持空。
- 默认 `ReadWrite` 行为不变；只读实例可执行查询、完整 verify 和一致 backup。
- 写准入在 commit gate 取得互斥锁前后检查，WAL append 另有第二道相同角色检查。
- ingest、checkpoint、空 rebuild queue 的 maintenance 均返回 `READ_ONLY_REPLICA`；拒绝前后 commit head、
  current WAL bytes、segment ID 和可见 Claim 数不变。
- `/health/ready` 对健康副本返回成功；metrics 为 `access_mode=read-only-replica`、`writable=false`。
- HTTP 写入返回 409、`retryable=false`；E2E 对拒绝前后全部 WAL 文件执行 SHA-256 对照并保持相同。
- 服务在只读角色下不启动后台索引维护 tick，即使维护间隔为非零。
- `replica-seed` 完整验证源inventory和文件摘要，拒绝嵌套/已存在/损坏目标；目标文件与manifest逐字节一致，
  并可再次执行backup verify、Database verify和只读查询。

## 已执行门禁

```text
cargo test --workspace --all-features
  PASS；根库 283 passed / 5 ignored；workspace crate、fault-injection、独立进程退出与 doc tests 全部通过

cargo clippy --workspace --all-targets --all-features -- -D warnings
  PASS

./scripts/check-formal-docs.sh
  PASS

./scripts/check-architecture.sh
  PASS；单文件上限、依赖方向、安全核心与 API 授权结构通过

cargo build --profile production --locked --bin cogniviumd
  PASS

TMPDIR=<持久ext4目录> COGNIVIUM_E2E_PORT=18137 ./scripts/test-e2e.sh
  PASS；包含生产进程重启、独立snapshot seed、seed副本查询、写拒绝、WAL字节不变及停止后的完整verify
```

E2E 工作目录位于 `${TEST_BLOCK_DEVICE}` 上的 `${PERSISTENT_DIR}` ext4，不使用 `/tmp` 或 tmpfs。该设备在当前环境中是虚拟块
设备，因此此结果只证明持久文件系统功能闭环，不作为物理 HDD cold/warm 性能认证。

## 性能判断

普通查询路径没有新增原子操作、分配、系统调用或磁盘读取；角色判断只位于写准入和只读实例启动控制面。
因此本轮不声称查询吞吐提升，也不需要以虚拟盘微基准决定算法默认。复制 generation 切换、lease 与传输加入后，
必须重新测量前台 P99、打开验证成本、滞后和回收干扰。

## 保持开放的硬门禁

1. 初始 snapshot、连续 WAL shipping、断点续传、认证与限速；
2. database/source identity、term 和 fencing token、提交连续性、重复包与乱序包；
3. 最大滞后、stale-read声明、跨主机备份/legal-hold引用协调与回收容量SLO；
4. 人工提升、旧主隔离、双主防护以及故障矩阵；
5. 当前提交在原生 x86-64 与 ARM64 runner 的相同测试、生产构建和 E2E；
6. 24小时、7天和30天长稳，以及指定物理 HDD 的混合负载认证。

提交`517d6a32afed10947ef5d38f23b065c7e7862d57`对应的远端
[run 35048133211](https://github.com/doiito/CogniviumDB/actions/runs/35048133211)在runner分配前被账户付款/
spending limit阻断；x86-64、ARM64和audit job均为`steps=[]`。这不是产品测试失败，也没有提供任何新的原生
架构证据，所以第5项继续保持开放。

加入初始snapshot seed的提交`73aee3f5c961a5af81805350a5ab99cc123704eb`对应远端
[run 35049767107](https://github.com/doiito/CogniviumDB/actions/runs/35049767107)；x86-64、ARM64和audit仍在
执行任何step前被相同账户限制阻断，portable consumer跳过，结论不变。
