# ADR-0392：Retention 常驻预算与 codec 会话预算分域

- 状态：Implemented `a9126e7c`；239项专项及严格Clippy/ARM64交叉通过，完整软件链待重验
- 日期：2026-10-07
- 基线：主线`1af82bb7`，ADR-0390工厂集成

## 1. 实际反例

完整workspace链于11:19:46 UTC退出101，主库510通过/1失败/5忽略。
`checkpoint_and_reopen_charge_page_codec_sessions_to_the_process_root`断言会话used应为0，
实际5279 B；证据`target/verification/integration-0390/persistent.SfupiB/`保留。
原因是Engine把专属page_codec_memory传给Retention资源；注册表和工厂新增常驻收费
因而被算入codec会话。旧provider的base/delta也潜在占用这个错误预算域。
这不是应放宽的零释放断言，更不能只调整metrics减掉常驻量或创建未受父池限制的预算。

## 2. 修复设计

共通SharedMemoryBudget新增`charges_to(ancestor)`只沿实际parent链检查账户身份，包含
自身，拒绝独立root、兄弟预算和反向父子。prepaid的原 sponsor不是实际递增收费父链，
不跨越该边界宣称每次新reserve都会收费给sponsor；原shares_account语义保持不变。

PageCodecRuntime增加只读`session_memory_charges_to(parent)`，复用共通关系，不暴露可
替换的预算字段。既有shares_session_memory精确身份检查保留给其他调用方。

Retention provider/build/scrub资源允许codec session预算等于或从属于其aggregate父池，
不接受只有相同上限但无实际祖先关系的预算。Engine传数据库retained root给Retention，
codec仍使用原page_codec_session_hard_bytes子池；前者计常驻/增量/工作空间，后者只计
codec会话，二者最终均受原数据库及进程总上限约束。保留delta overlay上限，不提高
codec或进程配额；每个实际分配只收费一次，aggregate probe仍只是瞬时预检。

## 3. 验证

1. 共通identity测试：自身、多层子、兄弟、反向、独立root、prepaid与其子；reserve实际
   计数、失败回滚和释放证明与charges_to一致，不以限额值相等当身份证据。
2. codec测试：子池会话在原cap下失败，父池竞争仍失败；session结束后used=0且常驻父池
   收费仍在。父池与子池无双重收费，销毁所有owner后归零。
3. 原Engine失败断言保持；增加启动即session used=0、Retention常驻费确实记入root、
   checkpoint/reopen后session归零，数据库销毁后root归零。
4. 重跑common/page-codec/Retention组件、Engine资源/Retention专项、strict Clippy、固定
   ARM64交叉及静态门禁，再对主线新源码跑完整workspace/production/SDK/ABI/E2E。

原失败不覆盖，忽略真实模型、物理HDD、原生ARM64、性能和生产认证仍独立未完成。

专项在11:35:36 UTC终态退出0；原Engine会话归零断言及新增销毁后总池归零均通过。
详见[预算分域验证](../RETENTION_MEMORY_DOMAIN_VERIFICATION.md)，不替代新组合完整验收。
