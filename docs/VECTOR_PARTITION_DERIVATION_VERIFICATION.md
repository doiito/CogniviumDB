# 分区数据页派生观察验证记录

日期：2026-09-28
状态：最终页观察与受治理FP32/route派生流水线 complete；完整format 1.3组合producer未完成

## 已交付

- `PartitionDataPageObservation`在最终data writer内部构造，只在同步回调期间借用页records；调用方不能修改或
  保存借用，也不获得算法私有量化结构。
- 每次观察复核page identity、非空record、单tenant/partition、严格tuple顺序、record count、page/header长度、
  offset到next-offset关系及partition范围。summary中的header CRC来自最终编码页。
- `PartitionDataObservationSummary`在全部页面与冻结plan逐项一致后交给一次性`finish`，包含record/page/tenant/
  partition计数、page-region bytes、locality layout摘要及page-region摘要。
- 旧构造函数维持无observer兼容；组合路径显式选择observed emitter。页面写入错误不产生观察，observer页级或
  finish错误使emitter无完成摘要且不能重用。输出仍是workspace私有文件，不会发布半成品。
- 空文件不伪造页面，仍以零计数和规范空摘要完成一次finish。
- `Fp32PointRouteObserver`以常量自身状态把每条观察转换为push-based `PointRouteRecord`：locator精确绑定partition、
  最终page offset/bytes、页内ordinal和page-header CRC。sink是可替换端口，输入仍为locality顺序，不能假定已按
  Resource ID排序；生产实现须接入既有External Sort。

## 自动化证据

多tenant、三partition、五个压缩页的测试逐页把观察到的offset/bytes/ordinal重新切片并调用生产decoder，完整
summary与全部typed key逐项相等；最终观察计数和两个摘要与精确build plan一致。另覆盖中间页故障、finish
故障、consume-once及空文件。FP32派生测试再按每条locator重开对应生产页，复核header CRC、页内record、typed
key和source commit。paged-vector完整测试为176项通过、2项库内介质测试显式忽略，另有3项持久介质
性能测试需要显式持久测试根。

## 未完成边界

观察端口本身不缓存派生记录，也不冒充跨文件完整性证明。Store-owned复合scratch现已把FP32观察流式转成
point-route External Sort/tree输入并发布两份独立验证final。下一步须把FP32/量化partition半区间合并为
directory记录并纳入完整generation计划。完成range scrub、查询、故障矩阵、原生双架构与物理HDD门禁前，format 1.3
保持不可发布。
