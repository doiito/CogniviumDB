# ADR 0310：分区数据页派生观察端口

- 状态：Accepted；先交付零复制观察端口与失败原子性，再接入受治理派生scratch和组合producer
- 日期：2026-09-28
- 关联：ADR-0299、ADR-0300、ADR-0302、ADR-0304、ADR-0308、ADR-0309

## 问题

format 1.3的partition directory和point route必须引用最终FP32/量化页的真实offset、长度、header CRC与页内
ordinal。若发布数据final后再扫描文件才能构建索引，会重复读取和解压完整数据，并在机械盘上形成不必要的
读写阶段；若在规划阶段模拟出的页信息直接当作最终locator，又无法证明writer重放没有漂移。

现有workspace一次只向一个`ArtifactFileEmitter`提供一个私有输出流，不能在同一回调中未经治理地打开第二个
临时文件。组合层因此需要一个独立端口：数据writer在实际编码每页时同步发布借用式观察，观察者把派生记录
送入后续受治理scratch；任一步失败都使当前私有final不可见。

## 决策

### 借用式页观察

`PartitionDataPageObservation`只在回调期间借用本页records，并携带经过page encoder计算的完整summary及
representation identity。构造时复核：

- page非空，record count、first ordinal、offset、长度和next offset一致；
- 所有record属于同一tenant/partition并保持严格tuple顺序；
- page identity与最终plan一致，partition ordinal和页内ordinal均可表示；
- header CRC来自最终编码page，而不是规划期预测值。

观察端口不暴露可变record或page buffer，不解释量化码，也不延长借用生命周期。FP32观察者可逐条生成
`PointRouteRecord`，locator使用page offset/bytes、页内ordinal和header CRC；FP32与量化观察者都可按连续
partition聚合range。

### 生命周期与失败语义

普通`PartitionDataFileEmitter::new`保持无观察兼容路径；组合producer必须使用显式observed构造。writer先完成
页面规范编码并写入同一私有final，再调用observer；这样底层写错误不会产生虚假观察。observer错误立即终止emit，
workspace不得发布部分final。
所有页面完成且writer复核冻结plan后调用一次`finish`，传入最终record/page/layout摘要。重复emit、重复finish、
finish前取派生结果或finish后继续observe均失败关闭。

观察者自身的存储、I/O和内存必须由组合计划计费。正式组合实现只能使用Store-owned scratch或直接有界消费，
禁止把全部point route保存在内存，也禁止使用路径型临时文件。空数据仍调用一次finish且无page观察。

### 精确计划与完整性

规划阶段可以用相同page kernel计算派生shape和容量，但最终索引内容只能来自实际emit观察。组合层比较规划与
实际观察的record/page/partition计数和locality layout摘要，再构建directory/point-route。最终FullArtifact scrub
反向打开locator和partition range；观察端口本身不是完整性证明，也不解除format 1.3硬闸。

## 验收

- Raw及压缩页、多页、partition切换和空文件的观察与最终decoder逐项一致；
- observer在首/中/末页及finish注入错误时final保持不可见，重试不复用污染状态；
- point locator页内ordinal、offset、bytes、CRC由最终页逐项反查；
- 观察额外内存、scratch、写入次数进入组合计划，百万级输入不随record count增长RSS；
- x86-64与ARM64产生相同观察语义，物理HDD门禁比较同步派生与发布后重扫的总I/O和尾延迟。

在受治理派生scratch、双数据组合、跨文件scrub、查询和非功能门禁完成前，format 1.3仍不可发布。
