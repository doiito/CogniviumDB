# 分块完整性树验证记录

- 日期：2026-09-17
- 规格：[ADR-0227](adr/0227-versioned-chunk-merkle-integrity-forest.md)
- 状态：通用resident内核、generation v2验证与store单次扫描builder已实现；Engine接入、外排、持久渐进scrub、物理HDD和当前提交双原生认证仍开放

## 已实现边界

`cognivium-integrity-tree`是provider-neutral独立crate，不依赖Engine、复制或具体文件系统。它交付：

- `IntegrityTreeAlgorithm` object-safe SPI、版本化key、保留内置ID空间、扩展注册表和未知算法失败关闭；
- `blake3-binary-v1`叶/父domain separation、ordinal/level绑定和奇数一元父节点；
- 64 KiB～64 MiB二次幂leaf、checked leaf/node/level/header/sidecar/内存计划；
- 外部不能构造或篡改字段的冻结`TreeBuildPlan`，以及公开只读资源收据；
- sidecar、node、header和leaf buffer均使用可失败分配，内存压力返回稳定limit错误而不是依赖隐式扩容；
- 固定大端二进制header、规范config与层目录、零保留字节、IEEE CRC、sidecar BLAKE3及文件BLAKE3；
- payload单次顺序构建、短I/O/Interrupted安全、范围叶验证、完整payload scrub和连续差异叶区间；
- typed `AuthenticatedRangeProof`与`FullPayloadProof`，不会把Manifest/root打开表述成payload已经读取。

当前实现把完整sidecar驻留内存，并由`maximum_sidecar_bytes`和`maximum_resident_bytes`在读取payload或分配大buffer前失败关闭。默认64 MiB sidecar上限在4 MiB leaf时约覆盖4 TiB单文件；更大sidecar需要后续层文件外排实现，不能通过提高上限绕过进程父内存策略。通用入口接受标准`Read`/`Write`/`Seek`；generation v2验证和store构建层已经注入同设备governor包装器、扩展算法注册表、父级共享内存与容量permit，Engine生产writer尚未接入。

## 格式与正确性矩阵

自动测试覆盖：

1. 0、1、leaf-1、leaf、leaf+1及五叶带尾部文件；
2. `[5,3,2,1]`奇数层归约，空文件显式单叶；
3. sidecar与resident内存精确边界，少1字节在payload I/O前拒绝；
4. 任意短读、短写和交替`Interrupted`与直接I/O生成逐字节相同sidecar；
5. 外层sidecar BLAKE3被攻击者重算后，header CRC/规范字段和父树仍检测损坏；
6. header和全部node区域每一个bit翻转均失败关闭；
7. payload叶、文件长度、sidecar截断/尾随、root和文件摘要损坏；
8. 非对齐范围向完整叶扩展、read-byte少1拒绝、空文件范围和完整scrub；
9. 相邻差异叶合并、有界range数量、相同root零差异和shape不兼容拒绝；
10. 算法缺失、保留ID、重复注册、非法leaf、配置上限，以及必须携带配置的扩展算法注册与计划分派。

固定跨架构fixture为3个完整64 KiB leaf加17字节尾部：

```text
root    2f48932d9f14d92152b06487edd8d0eee3af7d76713e7e9a8d1007a1ee846d4d
file    71d37b8302636997ec0a54969d0804d10f664620a00645bc8703af3edc106bff
sidecar bf2b3b8fb8c9b9830b5eefe57ed3d68a49cb9a98015e693b0efb192dd061a486
bytes   480
```

该golden当前只在本地x86-64执行通过；必须由原生ARM64生成相同480字节并双向消费后才能关闭双原生门禁。

## 本切片命令

```bash
cargo test -p cognivium-integrity-tree
cargo clippy -p cognivium-integrity-tree --all-targets -- -D warnings
cargo check --workspace --all-targets --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-targets --all-features -- --test-threads=4
cargo build --release --locked --workspace --all-targets --all-features
cargo fmt --all -- --check
./scripts/check-formal-docs.sh
./scripts/check-architecture.sh
```

上述命令在本提交的本地x86-64工作区全部通过。带物理介质、冷缓存或双原生凭据要求的性能/互换测试按硬门禁保持`ignored`，不计为通过证据。

## 未完成门禁

- replication generation Engine生产入口、backup/restore/clone/promotion全流程；
- sidecar超过resident上限时的受治理逐层外排、owner marker及exit故障矩阵；
- 范围读取返回payload owner而不二次读取的上层集成；
- 持久scrub cursor、批次prefix accumulator和重启续扫；
- 差异同步协议、断点目标写后回读和损坏块定点修复；
- `/dev-data`生产profile规模工具、独占物理HDD 1/4/16 MiB至少30对及前台P95/P99干扰；
- 当前提交原生x86-64/ARM64逐字节fixture、互换消费和完整质量门禁。

因此本切片不改变生产generation默认格式，也不授权Merkle、额外SIMD、Direct I/O或`io_uring`默认路径。
