# 分块完整性树验证记录

- 日期：2026-09-17
- 规格：[ADR-0227](adr/0227-versioned-chunk-merkle-integrity-forest.md)、[ADR-0233](adr/0233-paged-integrity-tree-reader.md)
- 状态：通用resident/paged reader、generation v2、Engine接入、store builder与持久渐进scrub已实现；有界builder外排、物理HDD和当前提交双原生认证仍开放

## 已实现边界

`cognivium-integrity-tree`是provider-neutral独立crate，不依赖Engine、复制或具体文件系统。它交付：

- `IntegrityTreeAlgorithm` object-safe SPI、版本化key、保留内置ID空间、扩展注册表和未知算法失败关闭；
- `blake3-binary-v1`叶/父domain separation、ordinal/level绑定和奇数一元父节点；
- 64 KiB～64 MiB二次幂leaf、checked leaf/node/level/header/sidecar/内存计划；
- 外部不能构造或篡改字段的冻结`TreeBuildPlan`，以及公开只读资源收据；
- 独立`TreeReadPlan`和严格`TreePageCacheConfig`，分页reader常驻量与sidecar大小解耦；
- sidecar、node、header和leaf buffer均使用可失败分配，内存压力返回稳定limit错误而不是依赖隐式扩容；
- 固定大端二进制header、规范config与层目录、零保留字节、IEEE CRC、sidecar BLAKE3及文件BLAKE3；
- payload单次顺序构建、短I/O/Interrupted安全、范围叶验证、完整payload scrub和连续差异叶区间；
- typed `AuthenticatedRangeProof`与`FullPayloadProof`，不会把Manifest/root打开表述成payload已经读取。

reader现同时提供resident与paged后端。paged打开在任何payload证明前仍顺序读取并强摘要完整sidecar、校验header和逐层重算parent/root，同时生成父内存计费的逐页强摘要目录；成功后只保留header计划、leaf buffer上界、固定页槽及每页32-byte摘要，连续渐进批次复用节点页，逐出后的页重新载入必须再次认证。默认64 MiB sidecar上限仍是显式I/O/格式边界而非完整常驻内存需求，只有配置与父内存计划同时允许时才能放宽。builder仍把全部节点驻留内存；超大树的有界构建需要后续分层回读/写入，不能把reader分页冒充builder外排。generation v2验证、store构建与Engine生产writer均已注入同设备governor、扩展算法注册表、父级共享内存与容量permit。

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
11. resident/paged的range/full证明一致、paged计划精确少1拒绝、重签结构损坏、短读/Interrupted、动态deadline、相邻渐进批次页复用及cache逐出后的底层位腐拒绝。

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

- builder节点超过resident上限时的受治理逐层回读/写入、owner marker及exit故障矩阵；
- 范围读取返回payload owner而不二次读取的上层集成；
- 差异同步协议、断点目标写后回读和损坏块定点修复；
- `/dev-data`生产profile规模工具、独占物理HDD 1/4/16 MiB至少30对及前台P95/P99干扰；
- 当前提交原生x86-64/ARM64逐字节fixture、互换消费和完整质量门禁。

因此本切片不改变生产generation默认格式，也不授权Merkle、额外SIMD、Direct I/O或`io_uring`默认路径。
