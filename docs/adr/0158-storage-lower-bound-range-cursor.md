# ADR-0158：Storage Lower-Bound Range Cursor 与 HDD 分页读取

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0042、0051、0075、0124～0127、0157

## 问题

现有 Columnar `SegmentCursor`/`LazyRowCursor` 固定从 row-group 0 开始，Delta 也只暴露全树 cursor。即使上层
visitor 收满一页就停止，下一页仍会重新扫描前缀；在 HDD 上形成 `O(page_count × prefix)` 的读取和解码，
不能作为 pending schedule 或其他生产分页查询的基础。

底层已经具备严格 `(resource_id, commit_seq)` 排序、每组 `min_id/max_id` 和持久 AVL lower-bound，应该在
不改变格式的前提下形成统一 range cursor。范围裁剪必须保留同一 Resource ID 的全部候选版本，否则可能
绕过较新 tombstone 或使旧值复活。

## 决策

### 1. 各 source 的 lower bound

- Columnar 以 `groups.partition_point(group.max_id < lower_id)` 定位第一个可能包含 lower ID 的 group；首组仍从
  组内开头解析 header，并跳过 `< lower_id` 的行，确保跨组重复 ID/版本完整；后续组顺序读取。
- Delta 使用持久树 `lower_bound_cursor((lower_id, CommitSeq(0)))`，构造只访问一条根到叶路径，不复制集合。
- Base、Run、Delta 的 lazy cursor 都从同一 inclusive lower ID 开始；禁止先按 commit 或 type 跳过版本。

### 2. MVCC range merge

Storage SPI 使用半开 ID 范围 `[lower, upper)`，分页 cursor 另带 `after`：`after` 必须位于范围内，返回结果
严格大于它；内部仍从该 ID 的第一版本开始合并，选出 snapshot winner 后才应用 exclusive cursor。这样不会
漏掉同 ID 的 tombstone或类型变化。

每页必须限制返回 rows、materialized bytes和deadline；lazy winner在payload allocation前按Resource ID、type URL、
row结构和payload长度进行checked准入。range merge把materialized batch所有权交给Provider，Provider移动字段形成
API row，不复制payload。visitor早停不得预读下一payload group。

source rows/groups、metadata/payload logical bytes、backend calls和device I/O分层计数必须在pending schedule
runtime接入前形成并发安全的逐operation receipt；不能用共享累计counter的前后差冒充单请求收据。

### 3. HDD 与硬件边界

row-group metadata 已在打开时验证，range seek只改变首组选择，不改变页 CRC、压缩或持久格式。首组及后续
连续 group 仍使用共享 positioned I/O 和 extent 合并；CRC auto/portable 在 x86-64/ARM64 结果一致。是否增大
extent、启用 `io_uring`/Direct I/O 或增加 SIMD，只由真实物理 HDD cold/warm、1/4/16并发和混合干扰 A/B
决定，不使用 `/tmp` 或虚拟盘缓存结果裁决。

## 实施顺序

1. Columnar eager/lazy lower-bound cursor及跨group重复ID测试；
2. Delta persistent-map lower-bound cursor及旧snapshot pin测试；
3. lazy MVCC range merge，覆盖update/delete/type change和上下界；
4. Storage SPI/LocalStorage bounded range scan；
5. 并发安全I/O收据、pending schedule分页worker、并发CAS、重试和持久HDD性能门禁。

## 硬门禁

1. lower 位于首/中/末、组间边界、同ID跨组和超出末尾时与全扫描oracle一致；
2. `[lower,upper)`及`after`不能漏掉tombstone、删除后重建或类型变化；
3. 第二页不得重新读取lower之前的row group payload；
4. early stop、deadline、bytes/rows上限失败后不返回部分成功；
5. corruption、CRC和codec错误保持原有fail-closed语义；
6. x86-64/ARM64产生相同结果与持久字节；
7. 真实HDD证据完成前不宣称物理介质性能认证。
