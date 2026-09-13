# ADR-0130：向量页路由的零复制候选范围遍历

- 状态：Implemented；物理 HDD 与双原生性能认证开放
- 日期：2026-09-14
- 关联：ADR-0031、0048、0128～0129

## 问题

format 1.1 的候选页路由已保证同一query每个route node至多读取一次，但当前遍历任务保存
`(NodeLocator, Vec<ResourceId>)`：root先复制全部候选，经过每层内部节点时又按child复制完整ID。
最坏高度8、最大候选100,000且ID可达4 KiB时，实际瞬时/累计复制成本与`rerank_query_scratch_bytes`
的固定三份候选估算不一致。实现虽在每层释放父vector，仍会浪费allocator和内存带宽。

此外，内部child locator按键序及postorder物理布局单调递增；把升序child插入LIFO栈后直接`pop`
会先访问最大offset，使HDD route读取倾向反向。该问题不影响正确性，却与顺向I/O设计相悖。

## 决策

### 1. 唯一候选authority

`PageRouteIndex::locate`继续要求输入候选按完整ResourceID严格递增。整个遍历只借用该唯一slice；pending
任务改为：

~~~rust
(NodeLocator, Range<usize>)
~~~

range引用原始slice的半开区间，不持有或复制ResourceID。root为`0..candidates.len()`。叶节点确认
命中时通过借用回调把候选直接交给下游页归组；route层不clone ID，也只在每个首次出现的data
locator clone一份fence。最终结果仍按完整ID排序。route/data fence、CRC、预算和错误码不变。

### 2. 内部节点的单遍分组

候选已有序，内部entry的完整key range严格有序、无重叠。对一个pending range线性扫描：

- 命中同一child的连续候选合并成一个index range；候选即使在base中缺失，只要词法上位于child
  fence内仍下推，最终由叶fence决定缺失；
- `None`关闭当前range，不把位于两个child fence之外的候选错误夹入任务；
- child变化时关闭前一range并开始下一range；leaf/internal kind不一致按corruption失败；
- 不建立`BTreeMap<NodeLocator, Vec<ResourceId>>`，每个节点只产生至多entry数的轻量任务。

decoder已验证child key ranges、level、locator单调且互不重叠；visited locator集合继续阻止别名和环。
若同一locator非连续重现，后续visited检查必须失败，不能合并掩盖格式损坏。

### 3. 物理访问顺序与内存准入

child按key序即物理offset升序产生。由于pending为LIFO，children以逆序压栈，使下一次`pop`取得最小
offset；同一父节点下route读取因此前向。跨父节点仍不承诺全局最优调度，因为保持树验证边界与一个
node payload同时存活比复杂seek调度更重要。

query内存最坏界改为显式组成：

- 去重候选及base候选拥有的ID存储；
- 每候选至多一个同时存活pending range的保守任务/visited locator开销；
- 一份最终命中ID、data fence与page target集合；
- 一个route node、一个extent、一个decoded page、codec session和Top-k。

不再以“每层一份完整ID”估算。所有checked算术在首次artifact I/O前完成；优化不能缩小logical I/O
预检，因为读取节点数上界没有改变。

### 4. SIMD与异步I/O边界

该循环主要执行变长UTF-8 key比较、二分entry和range组装，不是稳定SIMD目标，不新增unsafe或
intrinsic。CRC与codec仍由已自检的x86-64/ARM64 runtime kernel处理；exact score顺序不变。

前向child顺序改善同步positioned I/O局部性，但不构成启用`io_uring`的证据。未来range batch backend
仍须通过物理HDD QD1/2/4、P95/P99、CPU、leaf block完成量和双原生门禁。

## 模块与实施顺序

1. 先为纯range分组状态机增加私有helper和覆盖None边界、child变化、末尾flush的单元测试；
2. `PageRouteIndex::locate`切换为range任务，移除候选的逐层clone和BTreeMap；
3. 增加多层树、大候选、缺失键和共享路径测试，证明结果、node去重与预算语义不变；
4. 更新rerank内存公式及其单调/边界测试；
5. 运行format canonical、buffered/external、Engine、workspace、Clippy、架构和双原生门禁；物理收益
   只由ADR-0129报告确认。

每个文件继续低于3,000行，range helper留在page-route查询模块，不扩大生产`lib.rs`。

## 验收门禁

1. 与旧语义oracle覆盖空、首尾、缺失、重复输入拒绝、单层/多层及最大合法ID；输出score/ID不变。
2. 记录型source证明每个locator一次、同父child按物理offset前向读取；damage仍在同一CRC层失败。
3. pending任务不拥有ResourceID；源码静态检查及内存拒绝测试证明首次I/O前准入、失败零读取。
4. 100,000候选内存估算checked、单调并覆盖range/visited/result/page grouping最坏所有权。
5. format 1.0读取、format 1.1 canonical四文件、HDD报告schema和public API不变。
6. 原生x86-64/ARM64正确性、workspace strict Clippy、正式文档、架构、E2E及3,000行门禁通过。

## 不采用

- 不在每层复制完整候选ID；
- 不用摘要或offset顺序代替完整ResourceID的键authority；
- 不缓存全部route node，也不为全局seek重排同时保留多个node payload；
- 不跨`None`候选空洞合并child range；
- 不因前向读取接口存在而默认启用异步、Direct I/O、SIMD字符串比较或更高queue depth。

## 实现与当前证据

`PageRouteIndex`现以原始候选slice加`Range<usize>`维护pending任务，内部节点用单遍状态机形成连续
child ranges并逆序压栈；叶命中通过生命周期绑定的borrowed callback返回。rerank页target集合保存
借用的`&str`，同一locator仅首次clone fence；query内存公式据此明确覆盖一个base ID及最坏每候选页
的first/last fence ID、range/visited节点、extent、decoded page、codec session与Top-k。

多层fixture使用8,000个全范围命中候选并加入root前后两个缺失键，验证结果严格有序、全部route
node恰好读取一次、root后首个source读取等于最低命中child offset。format 1.1 exact rerank、预算零
I/O拒绝、相邻页extent、route损坏、buffered/external canonical及format 1.0兼容测试均保持通过。
workspace all-features strict Clippy、架构与正式文档门禁通过；物理HDD和原生x86-64/ARM64性能门禁
仍由ADR-0129管理，未由软件测试关闭。
