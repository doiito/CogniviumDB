# ADR-0262：有界远端 Merkle 修复规划

## 状态

已接受，按本文实现。

## 问题

现有修复执行器能够复用完整文件、替换完整文件或按 Merkle 叶区间修补，也能在发布前完成物理与 Engine 语义证明；远端传输已经提供代际 Manifest 发现和严格 extent 协议。但是生产调用方仍需自行构造差异报告。对大型但仅有少量变化的文件一律选择完整替换，会重复传输和写入绝大多数未变化字节；通过重新扫描两端完整 payload 求差异同样不符合 HDD 场景。

规划本身不是发布授权。它必须拒绝代际漂移、损坏 sidecar、资源越界和不完整响应，而且不能削弱执行、最终读回、语义校验和耐久发布已有的证据链。

## 决策

### 1. 可复用的传输无关规划入口

`LocalGenerationStore` 提供远端差异规划入口，输入为已验证且仍为 CURRENT 的 basis、远端 Manifest、`GenerationRepairExtentSource`、逻辑计划限额、独立规划限额和父级内存预算。HTTP 只是 extent source 的一种实现；规划算法不依赖 URL、认证方式或具体客户端。

规划先验证 basis 的路径、CURRENT 指针和持久 Manifest 身份，再验证 source 是同 seed、lineage、source、term 下严格向前且直接以 basis 为父的代际。任何网络读取之前完成这些身份检查。

### 2. 独立规划会话身份

规划会话 digest 绑定 basis/source 代际与 receiver 摘要、逻辑限额和规划限额。规划期 sidecar extent 使用该 digest，执行期 extent 使用后续 execution-plan digest。二者域分离，禁止把尚未生成的执行计划身份伪造为规划身份，也消除逻辑计划依赖 extent 身份的循环。

### 3. 仅为兼容且已变化的 Merkle 文件求差异

路径、长度、算法 ID/版本、算法配置摘要、叶大小、叶数及 sidecar 形状兼容，而且文件身份不同，才进入 Merkle 差异规划。新增文件、Flat 文件、树形状不兼容文件直接由通用逻辑规划器选择完整替换；身份完全相同的文件直接复用。

对每个候选文件：

1. basis sidecar 通过受 Device I/O governor 管理的分页 reader 打开，并冻结命名文件身份；
2. source sidecar 通过严格 whole-sidecar extent 拉取，精确读取声明长度、检查 EOF、BLAKE3 和 Manifest 身份；
3. source sidecar 以所有权转移方式打开 resident tree，避免一次额外同尺寸复制；
4. 使用分层树差异算法从根向叶剪枝，生成规范、摘要绑定的连续叶区间；
5. 立即释放该 source tree，再处理下一文件。

这避免重新读取两端完整 payload。规划期网络成本至多为候选 source sidecar 总量；执行期只传输差异 payload 区间和最终 source sidecar。完整 payload、sidecar 及语义证明仍在执行和发布阶段验证。

### 4. 资源与失败语义

规划限额独立约束：候选文件数、累计 source sidecar 网络字节、单文件 sidecar 字节、累计比较节点、累计 range、累计差异叶、分页缓存、resident 上限和绝对截止时间。所有加法和架构宽度转换均检查溢出；在打开响应 body 前检查声明值，在每轮读取和树遍历中检查 deadline。

父级内存预算在首个网络或文件读取前一次性预留规划 resident 上限；本地分页树继续使用代际完整性 runtime 的受治理内存。任何失败均不创建代际、不切换 CURRENT、不写 basis，也不产生可发布 workspace。receipt 报告实际 sidecar 网络字节、比较节点、range、差异叶和保留 resident 字节。

### 5. 证据边界

差异报告只决定“尝试传输哪些区间”，不证明候选可以发布。服务端或网络即使返回错误但格式自洽的树，也必须在 source sidecar 摘要/树父节点校验、区间 proof、最终完整文件读回、Manifest 一致性和 Engine 语义验证中的至少一处失败关闭。

## 验证门禁

- owned sidecar 打开与原 reader 打开逐字节/差异报告等价，并拒绝摘要、父节点、长度和 deadline 错误；
- 稀疏变化的真实 Merkle 代际经 HTTP 规划为 range patch，payload 网络字节显著小于完整文件；
- Flat、新增、形状不兼容和密集变化文件确定性降级为完整替换；
- 错误 source 身份、短 body、坏摘要、损坏树、range/节点/网络/内存/deadline 越界全部失败关闭，目标根字节不变；
- x86-64 与 ARM64 原生门禁、正式文档中立门禁、每文件不超过 3000 行继续强制。

## 后续边界

本 ADR 交付可复用远端 Merkle 规划内核，不等同于完整运维入口。自动串联 Manifest 发现、规划、执行、语义验证、发布、恢复和结构化 receipt 的 Engine/CLI 编排另行设计；跨主机 TLS/证书轮换、物理 HDD 30 对认证和双架构原生证据仍是生产启用门禁。
