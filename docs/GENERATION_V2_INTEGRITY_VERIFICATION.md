# Generation V2 分块完整性验证记录

- 日期：2026-09-17
- 规格：[ADR-0228](adr/0228-replica-generation-v2-integrity-integration.md)
- 状态：Manifest、单次扫描store builder与Engine显式生产writer已实现；默认切换硬门禁仍开放

## 本切片已证明

- 既有`ReplicaGenerationManifest::new`继续生成format v1，原generation canonical digest golden不变；
- v1 JSON不出现Merkle或完整性总量字段，并由固定JSON wire BLAKE3防止字段顺序/编码漂移；
- v2使用独立摘要域，Flat和Merkle记录不会发生摘要域混淆；
- v2即使全部文件为Flat也必须在线携带两个值为0的完整性总量字段，缺失字段拒绝反序列化；
- Merkle记录的payload长度、完整文件BLAKE3、配置、leaf/node/level数量和sidecar长度必须匹配通用checked plan；
- Receiver控制文件保持Flat，v1禁止任何Merkle状态；
- sidecar路径由排序后文件ordinal规范生成；
- parent链允许v1到v2升级，拒绝v2到v1隐式降级；
- 未知字段、未知版本、总量、root、文件摘要、sidecar长度及generation摘要篡改失败关闭。
- Manifest使用算法无关`TreeShapePlan`校验持久形状，扩展算法由注入注册表解析；测试扩展算法已完成构建、发布、最终重开和`current()`完整证明；
- `integrity/`仅在Manifest确有Merkle成员时允许，sidecar由全局文件ordinal唯一推导；缺失、未知、截断、同长度损坏、符号链接、payload叶损坏均失败关闭；
- `GenerationIntegrityRuntime`持有注入注册表、格式上限和父级共享内存；少1字节在sidecar或payload I/O前返回`MEMORY_BUDGET_EXCEEDED`，错误与unwind后used均回到0；
- 发布依次执行成员sync、sidecar/tree与完整payload证明、Manifest sync、目录sync、rename和最终namespace完整重开；V2 sidecar sync的Error/unwind均只留下无CURRENT或完整CURRENT；
- `LocalGenerationStore`和`LocalGenerationReader`均提供显式受治理运行时入口；旧入口遇到Merkle不会隐式创建独立预算或降级为Flat。
- store builder在源payload单次顺序扫描中同时产生完整BLAKE3和Merkle树，构建前完成父内存、allocation unit容量、Manifest增长与全部tree plan准入；只读receipt和staging私有capability阻止手工或跨staging sidecar发布；
- Engine以共通generation模块连接seed、advance、serve、online refresh和promotion。V2冻结阶段只记录文件身份、长度和provider已有摘要，不为补摘要预读payload；V1兼容路径仍只顺序Hash一次；
- `DatabaseRuntime`注入冻结算法注册表，generation内存来自操作`ResourceGovernor`的child pool。未知扩展算法在目标根变化前失败，读取V2时缺少匹配runtime不会降级；
- Engine E2E已覆盖Merkle V2 seed、幂等命中、V2 advance、在线refresh、V1→Flat V2、V2→V1拒绝、扩展算法seed/reopen与数据库语义verify；独立admin进程覆盖Merkle V2 seed/install/verify/replay/promotion；正式admin和server CLI提供一致的显式V1、Flat V2及Merkle V2配置，默认保持V1；
- seed/install机器回执记录格式、payload/sidecar文件数和字节、builder resident峰值与容量permit。

固定本地x86-64 golden：

```text
v1-json-wire  a78d6a4e4a0d04a3c5def4d23db79e69dec7cb18c0fda7a9524d6f05addc33d8
v2-generation 8c1b4cebbd740171dc2053baad8d210f075ef9e2afd3262b8a13268164f673cb
v2-json-wire  a874c06d27b738585baf157d5ae7193a2ce6f014058daf232fdc1d1f83530321
```

这些值仍需原生ARM64独立生成并逐字节互换消费，当前不能关闭双原生门禁。

## 已执行命令

```bash
cargo test -p cognivium-replication-local --all-targets --all-features -- --test-threads=4
cargo clippy -p cognivium-replication-local --all-targets --all-features -- -D warnings
cargo check --workspace --all-targets --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-targets --all-features -- --test-threads=4
cargo build --profile production --locked --workspace --all-targets --all-features
cargo fmt --all -- --check
./scripts/check-formal-docs.sh
./scripts/check-architecture.sh
```

上述命令在本提交的本地x86-64工作区全部通过；要求物理介质或双原生凭据的测试依照门禁保持`ignored`，不计为通过证据。

## 尚未证明

- V2 generation的独立backup/restore与reclamation完整E2E矩阵；
- Engine层全部发布边界的V2 Error/unwind及独立进程exit矩阵；store builder层矩阵已覆盖但不能替代上层证据；
- production profile下freeze零payload读取和builder单次设备读取的持久设备账本；
- 范围认证上层payload owner、差异同步和持久渐进scrub cursor；
- 原生x86-64/ARM64互换与物理HDD 30对性能认证。

因此默认production writer仍保持generation v1；V2仅能显式配置用于受控验证，不能依据本切片改变默认值或启用额外SIMD、Direct I/O、`io_uring`或sidecar压缩。
