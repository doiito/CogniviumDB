# ADR-0225：副本认证 Manifest 链与分层完整性校验

- 状态：Implemented；Merkle v2、物理HDD规模与原生ARM64证据仍为开放硬门禁
- 日期：2026-09-17
- 关联：ADR-0048、0131、0223、0224

## 问题

受管副本的 generation Manifest 已保存每个文件的路径、长度与 BLAKE3，并把父 generation digest 纳入本代 canonical digest。若在线祖先解析和低频回收都把这个“完整内容证明”实现为再次读取每个数据库文件，会在容量较大的 HDD 上反复产生全盘顺序读；回收器甚至会先读取即将删除的 payload。这既放大机械盘维护干扰，也把“删除授权证明”和“介质内容 scrub”错误耦合。

## 决策

### 1. 明确现有证明结构

当前格式是扁平认证文件清单加 generation hash chain，不是 Merkle Tree：

- generation digest 绑定格式版本、父 digest、receiver state digest、严格排序的文件路径、长度和每文件 BLAKE3；
- 目录名绑定 head 与 generation digest 前缀，祖先匹配最终比较完整 digest；
- 因而一个子 Manifest 的 parent digest 已认证父 Manifest 的全部声明，但不会自动证明父 payload 当前仍逐字节完好。

不把“读取已保存的 root/digest”表述为重新验证了底层数据。任何完整内容证明仍必须读取相应 payload，或在实际读取时验证被认证的分块叶子。

### 2. 三层校验接口

校验按用途拆成独立层级，调用方不能用低层级冒充高层级：

1. **Manifest/chain proof**：有界读取 `GENERATION.json`，验证 canonical digest、目录名、parent digest、receiver identity/head/revision 单调性。在线追赶的中间代只需要这一层。
2. **Namespace deletion proof**：在根发布锁内枚举真实目录，拒绝符号链接、特殊文件、未知或路径冲突成员，并核对 Manifest 声明的路径与长度。回收只需要这一层、expected-current fence 和数据库独占 lease；它不读取即将删除的 payload。
3. **Full content proof**：对所有文件重算 BLAKE3，验证 receiver envelope，并在成为活动路由前打开数据库执行完整 `Database::verify`。最终候选、发布读回、显式管理 verify 和后台 scrub 使用这一层。

稳态 CURRENT 未变化时仍只做有界控制文件读取。回收专用 open 不先完整读取 CURRENT，再在回收函数中重复读取；完整 namespace 证明在任何 rename 前完成一次。

### 3. Merkle Tree 的适用边界

Merkle Tree 不用于解决回收扫描：删除安全不需要证明待删 payload 的每个字节，树根本身也不能在不读取叶子的情况下证明介质没有静默损坏。

后续 generation v2 可以引入按文件分块的 BLAKE3 Merkle 索引，用于大文件范围读取、差异同步和渐进 scrub，但必须同时满足：

- 固定、跨 x86-64/ARM64 字节一致的 domain separation、chunk size、奇数节点规则和规范序列化；
- generation Manifest 绑定文件长度、chunk 参数、树根和树索引文件摘要；
- 每次实际范围读取验证覆盖范围的叶与认证路径，页内 CRC 继续承担快速局部损坏检测；
- 后台 scrub 以持久游标最终覆盖全部叶，管理 full verify 仍可要求一次完整遍历；
- 内存、索引大小、额外随机读、构建写放大及前台 P95/P99 干扰通过真实物理 HDD、原生 x86-64/ARM64 配对门禁后才可默认启用。

未满足这些条件时，保存 Merkle root 只能证明元数据自洽，不能作为跳过数据读取的完整性声明。

## 模块边界

```text
generation_store/
├── inventory.rs     # namespace proof 与 full content proof
├── service.rs       # Manifest-only 祖先解析；CURRENT 完整证明
├── reclamation.rs   # expected-current、namespace、lease、耐久删除
└── mod.rs           # bounded Manifest loader 与发布期 full proof
```

各接口返回不同类型或保持私有，避免调用点仅凭布尔参数降低校验级别。单文件继续受 3,000 行硬门禁。

## 验收门禁

1. `g1 -> g2 -> g3` 追赶只对最终 `g3` 做 payload 完整性读取；父 Manifest 缺失、digest/身份/单调性损坏仍失败关闭。
2. 中间代 payload 损坏不被错误宣称为已校验，但不阻止完整且可验证的 `g3` 成为活动代；管理 full verify 仍能报告该损坏。
3. 回收的 payload read bytes 为零；未知项、符号链接、特殊文件、路径/长度不一致、CURRENT fence 变化均在第一次 rename 前零删除失败。
4. 最终候选 payload 损坏、receiver 损坏或数据库语义损坏继续阻止切换。
5. 持久盘 A/B 分别记录 generation 数、文件数、逻辑 payload、后端 read calls/bytes、wall/CPU 与前台干扰；不得用 `/tmp` 或 warm-cache 数字声称物理 HDD 收益。
6. 原生 x86-64 与 ARM64 执行相同故障、格式和互换 fixture 门禁；当前缺少的物理 HDD/ARM64 证据继续保持认证关闭。

## 不采用

- 每轮回收先重算所有候选 BLAKE3：成本与删除安全无关，会造成重复 HDD 扫描。
- 只校验 Manifest 后声称 payload 完整：摘要声明不是介质重读证明。
- 仅保存 Merkle root 后跳过叶验证：无法发现 root 发布后的静默数据损坏。
- 用 mtime/ctime 作为内容真实性：时间戳不是密码学证明，也不是跨平台稳定格式。

## 实现与验证证据

`generation_store::inventory` 现分别提供完整内容证明和 metadata namespace 删除证明；`service` 对 CURRENT 末代执行完整证明，对中间祖先只读取并验证被 parent digest 认证的 Manifest。在线回收通过专用 open 避免预先完整读取 CURRENT，再以服务活动代 expected-current fence、一次完整 namespace 预检和数据库独占 lease 完成耐久删除。

持久 `${PERSISTENT_DIR}` 测试创建 2 MiB 旧代 payload，回收期间受治理读取量小于 payload 的四分之一并成功删除，证明没有流式读取待删内容；同长度中间 payload 损坏由 full proof 检出，但 Manifest 链解析不冒充该 payload 已 scrub，移除祖先 Manifest 后则按稳定 transition 错误失败。真实服务 E2E 覆盖回收先于刷新到期的时序，expected-current fence 保留 g1→g2→g3 链，切换后才回收中间代。

全 workspace/all-targets/all-features 测试、strict Clippy、production profile build、正式文档与架构门禁通过。该证据不包含独占物理 HDD cold-cache 30 对、原生 ARM64 或跨架构 Merkle fixture，因此不授权 generation v2 或新的 SIMD/Direct I/O/`io_uring` 默认路径。
