# ADR-0159：Deletion Schedule 固定 Head 有界选择器

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0153、0155～0158

## 问题

Deletion Ledger已经把每个物理域的pending obligation原子写入按`domain/next_at/source_commit/tenant_digest/deletion_digest`
排序的Storage行，Storage也已经提供真实lower-bound半开范围页。但直接把range row交给proof provider仍不安全：
schedule可能与Ledger revision不一致，分页期间commit会推进，伪造或陈旧行不能成为物理删除授权。

选择器还必须跨tenant按物理域工作；如果每次先扫描某tenant或完整type，HDD会重复读取无关前缀，无法形成
可持续维护队列。

## 决策

### 1. 可证明的domain/due范围

每个物理域形成半开Resource ID范围。lower是该域、最小合法`next_at=1`的编码前缀；普通cutoff的upper是
`cutoff+1`的时间前缀，`i64::MAX`则使用下一domain前缀。由于时间采用符号位翻转后的固定16位hex，所有且仅有
`next_at <= cutoff`的该域key落入范围。逻辑可见性域永不形成schedule范围。

continuation是选择器返回的opaque Resource ID capability，只能原样传回；Storage内部从同一ID的第一物理版本
开始MVCC合并，再应用exclusive after。跨域、超cutoff或任意构造cursor在I/O前/范围准入阶段拒绝。

### 2. 固定head交叉证明

选择器在commit guard内同时固定Engine durable head与Storage head，并只使用该Storage snapshot。每个schedule row：

1. 严格解码version/type/schema/key/row commit；
2. 验证domain、due cutoff和attempt形状；
3. 以payload中的tenant/deletion ID精确点读同snapshot的Deletion Ledger；
4. 核对source commit、revision、revision commit以及该domain仍为无proof的Pending；
5. hold存在或任一身份不一致都按corruption失败关闭，不作为普通skip。

选择结果携带`authority_head`和expected revision，仅用于后续worker复核；它本身不是proof，也不授权提交。
proof provider仍需在当前固定head验证，最终commit继续由revision CAS和head fence保护。

### 3. 资源与失败语义

请求分别限制candidate count、schedule page materialized bytes、Ledger validation logical bytes和deadline。Storage
在payload allocation前执行页字节准入；Ledger逐项点读、累加checked logical bytes，不收集完整Ledger集合。
任何错误不返回部分page。恰好满页可返回一个最终cursor，下一页允许为空。

本阶段不以共享累计I/O counter前后差生成单operation receipt。并发安全的range/point I/O receipt必须在自动worker
启用前完成；没有receipt时不能声称真实HDD调度效率已经认证。

## 模块边界

- `deletion_ledger/schedule.rs`：规范key、domain/due范围、严格row codec；
- `deletion_ledger/selector.rs`：固定head、Ledger交叉证明、分页合同；
- `deletion_ledger/reconcile.rs`：单candidate provider验证与revision提交，不复制选择逻辑；
- 后续`deletion_ledger/worker.rs`：逐candidate运行、并发skip、退避、receipt和指标。

所有文件继续受3,000行硬门禁；selector不进入`engine.rs`。

## 硬门禁

1. 六个物理域在最小/普通/最大cutoff下与全schedule oracle完全一致，绝不包含相邻域；
2. 两页无重复，boundary key全部版本经MVCC后只返回winner；
3. schedule与Ledger的tenant、ID、source、revision、commit、pending state任一漂移失败关闭；
4. rows/两类bytes/deadline少1单位时不返回部分成功；
5. 选择后并发ack、其他domain revision推进或head变化不能绕过reconcile fence；
6. x86-64/ARM64范围字节、顺序、错误和结果一致；
7. 真实HDD证据必须在持久非tmpfs路径记录cold/warm、1/4/16并发、逻辑/后端/物理I/O和P95/P99。

## 非目标

- 本ADR不伪造六个物理proof provider，不把schedule存在当成擦除证明；
- 不改变CRC、压缩、页格式、extent或默认I/O backend；
- 不在缺少物理HDD和双原生证据时启用新的SIMD、Direct I/O或`io_uring`默认路径。
