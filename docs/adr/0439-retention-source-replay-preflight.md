# ADR-0439：源回放的无副作用准入预检

- 日期2026-10-09；基线17a70e4b；状态：已实施，专项L1/L2/strict/static/cross通过
- 目标：减少必然拒绝请求的工作区写入与sync；不削减原始完整生产范围

53caa14a先设计并以真实Engine零I/O反例证明旧路径失败；bd41c29d实施。
新增5/相关209共214不同用例成功，原默认并发runtime29及Ready20/33/3矩阵
通过。已关闭确定的额外I/O反例，不宣称全部历史间歇超时根因已修复；
HTTP build及其余生命周期/完整生产认证仍开放，见[验证](../RETENTION_REPLAY_PREFLIGHT_VERIFICATION.md)。

## 证据与计划

ADR-0438默认并发runtime 28通过/1失败；原10秒用例的exhausted-publish
阶段累计2.956秒，profile仅约3.13ms。源预算已经明确为0，却在源scan之前
创建工作区并执行约41个metadata操作/136字节I/O。源最终仍正确拒绝，但这类
可预知失败不应先占用磁盘。新/旧隔离通过不能解释全部并发超时，本优化不
预先承诺关闭间歇根因；保留原失败、期限、并发及命名矩阵数量。

顺序：先给原真实Engine用例添加exhausted-publish前后I/O完全不变的反例，
冻结候选取得旧行为失败；再实现下述最小SPI与原父账本检查。精确L1闭环后
进行一次相关组件/Engine默认并发L2，最后记录实际结果；不通过重复挑绿
代替根因分析，不开放HTTP、不合入主线直到所需门禁关闭。

## 通用设计

1. common ResourceBudget新增ensure_candidates(count)，与ensure_io对称：
   检查原期限及完整数目是否可容纳，不扣减/退款/克隆/新建账本。usize最大值
   不作加法，没有溢出。原consume_candidates保持原行为/错误码。
2. RetentionGenerationSource新增对象安全preflight_replay(deadline)可选方法，
   缺省仅检查期限。该方法必须只检查驻留状态，不扫描源、不发I/O、不创建
   文件，成功不分配，拒绝沿用有界StableError；不消费预算或延长期限。
   未知实现不通过猜测行数误拒绝。它不是读取
   健康证明、完整源工作计划或预留，不能取代后续每次真实scan的原收费/校验。
3. Engine AuthorityRetentionGenerationSource实现该方法，在原source_work
   with_budget里检查至少1个candidate，caller与原期限取min。当前governed
   全源扫描即使为空也会计至少delta source dispatch 1单位，依据原Storage
   TypeScanBudget和empty_input_still_charges_the_delta_source测试；不是用
   投影输出行数估算工作，也不增加新的固定收费。只捕捉确定不够的0预算；
   正数预算仍可能在真实扫描时因全部physical输入收费失败。预检成功不保证
   扫描成功，另一个owner消费后必须由原scan再次拒绝。
4. PreparedRetentionBuild在原冻结plan/source/父身份及operation内存探测
   之后、创建algorithm operation/工作区之前调用source预检。原验证预算、
   final-open/FullArtifact、exact-seed恢复与所有耐久sync均不改；正常成功
   制品逐字节不变。预检失败/drop/unwind释放原owner/费用，不产生制品/WAL。
5. 不把物理恢复与此预检混淆。已完成的exact-seed隔离receipt仍必须保留；
   之后预检失败仍按0438返回物理进展，不删除隔离、自动Failed或充值预算。

## 细节与性能

common纯O(1)比较；Engine一次原账本try-lock/检查，缺省provider一次期限
检查。成功没有新堆分配、registry、Engine提交锁、后台任务或持久格式。预检后
有竞态是安全的：这里只提前拒绝，实际scan不会被跳过或替换。既有parent
memory probe仍先执行，不用预检掩盖冻结身份/父内存错误。

改动隔离在common、retention-api、runtime和Engine capture，不在分页算法
分支实现政策；新增provider按自身已知必要条件可扩展。每文件仍≤3000行。
本轮用实际I/O差值验证避免工作，wall只作诊断，不宣称HDD/SLA/P99加速。
生产成功路径CPU开销/N认证在稳定功能批次执行，不切换存储/压缩/I/O默认。

## 验证卡与失效范围

负责人主代理；风险为公共SPI/共享预算与构建错误边界。直接消费者为Paged
factory、Engine source/runtime/build、source profile和原Ready故障/恢复流程。
旧0438证据保留但新调用链需补验，不能从旧候选拼成新完整通过。

- L1：真实Engine exhausted回放零新增I/O反例；ensure_candidates精确/超额/
  零/最大值/到期且原余量不变；可选SPI缺省不扫描，错误原样传播。
- 真实Engine resident/checkpointed source预检失败/成功均无扫描/I/O/扣费，
  预检后原扫描照常扣费并可拒绝；非零head空四表成功不被误拒绝。
- 实际工厂prepare后provider预检Error/panic：无publish/open/源二次扫描，
  原费用退款；缺省provider继续实际publish/open/full verify。
- L2：common全部；retention-api全部；runtime全部、Paged factory及source
  profile消费者；Engine projection/runtime默认并发（含原失败）、原生build
  正负/恢复/WAL20/进程33/prepare后期限3，验证后者无样本减少。未变HTTP/SDK
  和Catalog/Storage/WAL组件全量不重复；稳定生命周期批次仍需L3/production/N。
- 冻结候选/runner，实际Cargo JSON/程序SHA/argv/inventory/终态、编译/执行
  分账；变更target strict、fmt/架构/正式文档及原ARM64 cross。原工具链
  Rust1.98.1/GCC14.2.0/musl、jobs2、8GiB保护、持久TMPDIR不变，不清盘/上云。
