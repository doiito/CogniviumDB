# ADR-0147：受治理Retention Delta持久快照内核

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0031、0068、0134～0146

## 问题

不可变分页base只能证明`base_seq`时刻的数据。若在线提交直接抬高Provider或Catalog watermark，查询会漏掉base之后的
Artifact、Chunk、Evidence或Claim变化；若每次提交复制完整delta集合，则写放大、锁持有时间和内存峰值都会随overlay线性增长。
此外，普通容器不能证明旧查询快照的生命周期内存仍受父账户约束。

## 决策

### 1. 严格连续的类型化批次

`RetentionDeltaBatch`显式携带`expected_previous`、`commit_seq`和有界mutation集合。`commit_seq`必须恰好等于
`expected_previous + 1`，且`expected_previous`必须等于当前delta watermark；无Retention变化的durable commit使用空批次
推进。Put携带完整`RetentionRecord`，Delete携带完整`RetentionKey`，同一批次禁止重复编码key。每条记录先执行规范
key/value round-trip和内嵌system-from不晚于提交序号的检查，整个批次成功前不改变可见root或watermark。

### 2. 四表独立的不可变持久root

Schedule、Chunk、Evidence、Claim各使用共通受治理不可变AVL map。map key是已经验证的规范编码key，value是Put记录或
tombstone；查询snapshot只做常数次`Arc` root clone，写入只复制每次修改路径上的`O(log N)`节点。旧root由并发查询pin，
其节点和key/value所有权继续由同一`SharedMemoryBudget`真实计费，最后一个owner释放后自动归还。

共通map增加lower-bound cursor：构造只访问一条根路径，迭代从首个`key >= start`的entry开始，不能为一次范围查询扫描
整个overlay。cursor栈峰值由调用方按配置最大entry数计算并在后续Provider operation计划中准入。

### 3. 失败原子性与硬帽

配置同时限制总overlay entry、单批mutation和overlay子账户字节。apply持有单写锁，先完成序号、类型、重复及最终entry数
预检，再从当前root构造四个影子root。任何分配失败会丢弃影子root，当前root、watermark及旧snapshot均不变；只有四表
全部成功后才用一次`Arc`替换发布。达到entry或内存硬帽返回稳定可重试/可重建错误，不删除base，也不伪造追平。

### 4. 分层边界

本ADR只交付可复用delta snapshot/apply/verify内核，不提前发布Catalog Ready/Active。下一阶段的组合Provider必须在一个
delta snapshot上完成base与Put/tombstone的有序合并，并保持dependency先完整验证后sink；Engine还必须从durable authority
生成每一序号批次、完成base到head连续追平及authority交叉证明后，才能CAS激活。overlay超限触发精确降级与shadow rebuild，
不能截断批次或从部分查询结果继续。

## 模块拆分

- `persistent-map`：通用lower-bound cursor及其旧root/随机序列测试；
- `retention-paged/delta/config.rs`：entry、batch、内存和cursor硬帽；
- `retention-paged/delta/model.rs`：公开类型化mutation/batch；
- `retention-paged/delta/state.rs`：四表不可变root与范围snapshot；
- `retention-paged/delta/store.rs`：事务预检、影子apply、原子发布及verify；
- `retention-paged/delta/tests.rs`：序号、故障、内存、旧snapshot和范围性质测试。

所有生产文件保持在3,000行以内，Engine投影、HDD reader、Catalog和worker不进入delta内核。

## 验收

1. lower-bound与标准有序map在随机插入/替换/删除及所有边界上等价，旧root不漂移；
2. 空批次连续推进，gap/regression/overflow、重复key、跨表record/key和未来system-from全部失败关闭；
3. 多表批次任一后段分配失败时四表、watermark和内存使用恢复到提交前；
4. entry/batch/父子内存少1字节拒绝不发布，释放查询snapshot后旧节点charge归零；
5. range snapshot从lower bound开始、按规范编码严格递增，tombstone与Put可区分；
6. verify受candidate/deadline预算约束并复核全部规范key/value、表归属和entry总数；
7. strict Clippy、全workspace、production fault/E2E、3,000行和正式文档门禁通过；
8. 原生x86-64/ARM64测试均通过；该内存结构不使用架构相关布局作为持久格式。

## 不采用

- 不为每次commit复制完整`BTreeMap`；
- 不在查询期间长期持有阻塞apply的读锁；
- 不允许跳号后用一个较大watermark掩盖缺失提交；
- 不让未受治理的旧root逃逸父内存账户；
- 不在delta内核引入io_uring、Direct I/O、压缩或自定义SIMD；这些技术只在HDD持久页路径经双架构消融后启用。
