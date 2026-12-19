# 分块完整性树验证记录

- 日期：2026-09-18
- 规格：[ADR-0227](adr/0227-versioned-chunk-merkle-integrity-forest.md)、[ADR-0233](adr/0233-paged-integrity-tree-reader.md)、[ADR-0234](adr/0234-bounded-external-integrity-tree-builder.md)、[ADR-0235](adr/0235-hierarchical-merkle-difference-and-immutable-repair.md)
- 状态：通用resident/paged reader、有界external builder、分层差异报告、generation动作、物理准入、耐久workspace及Flat文件修复执行/恢复、generation v2、Engine接入和持久渐进scrub已实现；Merkle range与最终发布、物理HDD和当前提交双原生认证仍开放

## 已实现边界

`cognivium-integrity-tree`是provider-neutral独立crate，不依赖Engine、复制或具体文件系统。它交付：

- `IntegrityTreeAlgorithm` object-safe SPI、版本化key、保留内置ID空间、扩展注册表和未知算法失败关闭；
- `blake3-binary-v1`叶/父domain separation、ordinal/level绑定和奇数一元父节点；
- 64 KiB～64 MiB二次幂leaf、checked leaf/node/level/header/sidecar/内存计划；
- 外部不能构造或篡改字段的冻结`TreeBuildPlan`/`TreeExternalBuildPlan`，以及公开只读资源收据；
- provider-neutral `TreeBuildWorkspace`只暴露逐层顺序流；external builder以固定64 KiB读写缓冲、单次payload扫描和层文件归约生成与resident逐字节相同的sidecar；
- 独立`TreeReadPlan`和严格`TreePageCacheConfig`，分页reader常驻量与sidecar大小解耦；
- sidecar、node、header和leaf buffer均使用可失败分配，内存压力返回稳定limit错误而不是依赖隐式扩容；
- 固定大端二进制header、规范config与层目录、零保留字节、IEEE CRC、sidecar BLAKE3及文件BLAKE3；
- payload单次顺序构建、短I/O/Interrupted安全、范围叶验证和完整payload scrub；
- root向下剪枝的分层差异定位、连续叶区间规范合并、两端身份绑定的`TreeDifferenceReport`，以及比较节点/range/deadline硬上限；
- typed `AuthenticatedRangeProof`与`FullPayloadProof`，不会把Manifest/root打开表述成payload已经读取。

reader现同时提供resident与paged后端。paged打开在任何payload证明前仍顺序读取并强摘要完整sidecar、校验header和逐层重算parent/root，同时生成父内存计费的逐页强摘要目录；成功后只保留header计划、leaf buffer上界、固定页槽及每页32-byte摘要，连续渐进批次复用节点页，逐出后的页重新载入必须再次认证。默认64 MiB sidecar上限仍是显式I/O/格式边界而非完整常驻内存需求，只有配置与父内存计划同时允许时才能放宽。external builder把每层摘要写入私有受治理scratch，父层只顺序读写，root确定后按规范层序流式生成最终sidecar；常驻内存不再包含节点总量。generation v2验证、store构建与Engine生产writer均已注入同设备governor、扩展算法注册表、父级共享内存与涵盖最终sidecar及逐层allocation rounding的容量permit。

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
9. 分层差异与叶级oracle一致、相邻叶合并、稀疏子树剪枝、节点/range精确少1拒绝、相同root零节点读取、shape不兼容拒绝及固定report digest；
10. 算法缺失、保留ID、重复注册、非法leaf、配置上限，以及必须携带配置的扩展算法注册与计划分派。
11. resident/paged的range/full证明一致、paged计划精确少1拒绝、重签结构损坏、短读/Interrupted、动态deadline、相邻渐进批次页复用及cache逐出后的底层位腐拒绝。
12. external/resident在空、边界、奇数和多层树上的sidecar/descriptor/digest逐字节一致，2 GiB shape的固定内存计划及少1拒绝；
13. payload、scratch层和最终sidecar全部经历短I/O/Interrupted，scratch尾随字节拒绝，成功后私有层文件为零；
14. generation容量包含最大逐层scratch取整峰值，并在叶层scratch已经落盘的Error、panic和独立进程exit后只恢复到安全私有状态；
15. resident/paged对相同差异产生逐字段相同报告，过期deadline在节点读取前失败，规范验证拒绝可重新摘要的相邻未合并区间。
16. generation动作计划同时覆盖复用、Flat/稠密Merkle整文件替换、稀疏Merkle范围补丁、新增与删除；差异报告错路径、重复、反向或错sidecar失败关闭，缺失报告安全退化整文件；九类逻辑上限精确值通过且少1拒绝，计划固定摘要、序列化往返、父链/receiver/term与结构篡改均拒绝。
17. generation物理计划覆盖payload/sidecar逐文件allocation取整、私有目录、plan、双ledger槽、Manifest/CURRENT及发布余量，并分别冻结basis读取、patch回读、最终full proof、写入、metadata、分页reader与父内存上界；七类物理上限精确值通过且少1拒绝，固定execution digest、JSON往返、未知树算法、超设备请求和重新摘要篡改均失败关闭。真实admission在staging为零时取得父内存与共享容量permit，能力释放后两者归零，父内存少1不产生目录或泄漏permit。
18. generation repair workspace以execution digest确定性命名，固定合同、逻辑plan、source Manifest和sequence 1 ledger同步后才发布目录，再以另一槽sequence 2提交`Prepared`；同任务幂等打开、store重开保留、无效候选回退、未知初始化成员不删除及父资源drop守恒通过。18个初始化边界与4个第二槽边界分别覆盖Error、panic和独立进程`exit(86)`，重开只能选择最后一个身份完整、槽位正确且与另一有效槽sequence相邻的ledger。
19. 固定512-byte workspace合同绑定四个身份digest、limits、环境、resident/capacity与PLAN/SOURCE长度，并具有跨架构golden及逐区域损坏拒绝；resume在该固定reservation中读取合同，父内存增长成功后才枚举/解析JSON，重新计算完整物理计划并验证CURRENT basis。真实store重开无需旧admission，按allocation unit扣除根/控制目录、合同、PLAN/SOURCE和实际ledger槽后只持有精确剩余容量；父内存少1、重新签名环境漂移与CURRENT变化均失败且资源归零。
20. ledger规范、coverage初值、显式状态successor、双槽发布和恢复选择由独立`repair_ledger`模块所有；固定合成v1 ledger JSON的BLAKE3为`7796f63182669023db44a675e259af98376784daaf5610ad49b549a6979a68d4`，防止模块拆分或后续执行状态增加时无意改变既有wire。workspace故障矩阵与全量replication-local测试继续证明最后有效槽选择和资源释放。
21. provider-neutral extent身份绑定execution/source/receiver、文件ordinal/path、完整文件/Merkle身份、payload或sidecar及规范叶范围；完整payload和范围请求的固定摘要分别为`9e28ece3d5995f7a7429ff8d8ad5f26e41f0769a0aa3b0d7a9d77371e39261af`与`c407ebe9745a61f8e0eb4674896ef955b563971a05b85e755d2208ded8f4d0d5`。object-safe source、零字节payload、最后非整叶、sidecar边界和重新签名结构篡改通过；响应身份、声明长度/摘要和header/body上限在Reader暴露前失败关闭。body流的精确EOF与实际摘要属于后续执行器门禁，不能由本项测试代替。
22. Flat复用与替换通过同一受治理文件内核执行，短读、`Interrupted`、短/长body、错误摘要、过期deadline和buffer上限均失败关闭；文件sync后重新打开全量回读并同步父目录，随后才提交sequence 4起的规范文件prefix。未checkpoint文件可重做，重开重新验证全部已完成prefix并重建coverage；位腐、未来成员、特殊成员和发布不确定性分别拒绝且保留证据。物理计划v3另外计入最坏resume proof读取，并保持ledger v1 wire digest不变。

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
cargo build --locked --workspace --all-targets --all-features --profile production
cargo fmt --all -- --check
./scripts/check-formal-docs.sh
./scripts/check-architecture.sh
```

上述命令在本提交的本地x86-64工作区全部通过。带物理介质、冷缓存或双原生凭据要求的性能/互换测试按硬门禁保持`ignored`，不计为通过证据。

## 未完成门禁

- 范围读取返回payload owner而不二次读取的上层集成；
- generation repair workspace的Merkle sidecar/range传输、逐范围断点回读、最终generation级full proof/语义verify和不可变新generation发布；
- `${PERSISTENT_DIR}`生产profile规模工具、独占物理HDD 1/4/16 MiB至少30对及前台P95/P99干扰；
- 当前提交原生x86-64/ARM64逐字节fixture、互换消费和完整质量门禁。

因此本切片不改变生产generation默认格式，也不授权Merkle、额外SIMD、Direct I/O或`io_uring`默认路径。
