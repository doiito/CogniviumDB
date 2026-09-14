# ADR-0156：Deletion Proof Provider 注册表与受验证令牌

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0124～0127、0153～0155

## 问题

Deletion revision 内核能够拒绝状态回退和伪造 successor，但不能判断一个物理 proof 是否确实来自相应
后端。如果 reconcile 直接接收 `DeletionProof`，任意内部调用者都能填入格式正确的 provider 字符串和
digest，把没有完成的物理擦除误标为 acknowledged。另一方面，六个域的后端、覆盖水位、读取成本和
重试条件不同，不能在 Engine 主文件中堆叠分支。

HDD 路径还要求 provider 的工作量是显式有界的。只限制返回条数而不限制逻辑读取字节、后端读取次数和
deadline，会让一次证明扫描完整 Storage、WAL、索引或备份目录，并在磁盘上形成不可控的长尾。

## 决策

### 1. 可扩展 provider 契约

`deletion-api` 提供对象安全的 `DeletionProofProvider`：

- provider 具有稳定 `ProviderId`、唯一物理域和固定 proof kind；
- 输入是已验证的当前 deletion record、固定 authority head、deadline，以及候选数、逻辑读取字节和
  后端读取次数硬上限；
- 输出 evidence 必须重新绑定 deletion ID、target digest、proof 和 I/O receipt；
- provider 只验证后端事实，不构造完整 successor，也不提交 WAL。

注册表按 `(domain, provider_id)` 路由，允许同一域注册多个算法/后端，但一次 reconcile 必须显式选择一个。
同一键重复、LogicalVisibility provider、空 registry 或身份冲突均失败关闭。

### 2. 受验证令牌

普通 evidence 是 provider 的不可信候选。注册表在 deadline 前后执行通用验证：

- record、authority head、pending obligation 和 hold 状态合法；
- provider 声明的 domain/kind/id 与请求及 proof 完全一致；
- evidence 绑定的 deletion ID 和 target digest 与 intent 完全一致；
- proof 水位位于 intent source commit 与固定 authority head 之间；
- digest、provider 字符串和 receipt 形状合法，工作量不超过请求硬上限；
- physical bytes/operations 必须同时存在或同时缺失，未知值不能记为零。

只有全部通过才返回构造字段私有的 `VerifiedDeletionProof`。后续 Engine reconcile 只接受此令牌，并使用
其 proof 调用 ADR-0155 的规范 successor 内核。客户端、HTTP、SDK 和通用 durable operation 不接收
provider evidence。

### 3. HDD、CRC、压缩和 SIMD 边界

receipt 分开保存 logical bytes、backend calls 和可选 leaf physical bytes/operations，不能把页缓存命中
解释成物理 HDD I/O。provider 必须使用分页/连续 extent 和已有 device governor；预算耗尽返回 retryable
错误并保持 pending。

proof 的 canonical digest 使用跨架构一致的 BLAKE3 字节规范。provider 读取的持久页继续使用共享 CRC
runtime dispatch；x86-64 与 ARM64 的硬件路径必须与 portable 产生相同结果。压缩只减少已验证的页/块
I/O，不改变 proof 格式。`io_uring`、Direct I/O 或新 SIMD 只有在相同输入、顺序、错误和收据语义下完成
真实物理 HDD 消融后才能选为 profile，不以 `/tmp` 或虚拟盘缓存结果启用。

## 模块边界

- `deletion-api/provider.rs`：provider trait、request/evidence/receipt、registry 和 verified token；
- `engine/deletion_ledger/reconcile.rs`：后续固定 commit guard、选择 provider、生成 successor 和 durable CAS；
- `deletion-paged`：后续 pending schedule 的页格式、游标与有界批次；
- backend adapter：后续分别实现 authority、WAL/PITR、index、cache、lease 和 backup 证明。

各模块不依赖 HTTP/SDK，文件保持 3,000 行以内。

## 硬门禁

1. 未注册、重复注册、错误域、错误 proof kind 或 provider identity 必须拒绝；
2. deletion ID、target digest、固定 head 或水位不一致必须拒绝；
3. hold 存在、域已 acknowledged 或 LogicalVisibility 请求不得执行 provider；
4. deadline、候选、逻辑读取字节或后端读取次数超限不得产生 verified token；
5. unknown physical I/O 与实测零物理 I/O 必须可区分；
6. 相同 evidence 在 x86-64/ARM64 验证结果和序列化 proof 一致；
7. 没有实际 backend adapter 前，六个物理 obligation 继续保持 pending。

## 实施顺序

1. 实现 registry、verified token 和错误矩阵；
2. Engine reconcile 只接受 verified token；
3. 实现原子 pending schedule 与有界游标；
4. 逐域接入真实 provider，并增加失败/重启/并发 worker/备份恢复测试；
5. 运行持久硬盘、真实物理 HDD、x86-64/ARM64 互换和长稳门禁。

## 不采用

- 不把 provider trait 的任意返回值直接当作已验证 proof；
- 不按域硬编码单一实现，避免以后更换索引、WAL、备份或 I/O 算法时改写状态机；
- 不把缺失 physical counter 记为零；
- 不允许 provider 绕过 revision CAS 或一次确认多个域。
