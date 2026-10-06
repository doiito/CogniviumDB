# ADR 0376：代际绑定的索引维护状态与激活收敛

- 状态：Partial / implemented；独立分支`7c3fc6c9`，完整验收仍在进行
- 日期：2026-10-06
- 关联：ADR-0373、索引代际激活/回滚与自动维护

## 实证与原因

周期回归在第8窗口head 191失败：新analytics generation 3的runtime/catalog水位一致，
但rebuild_queue仍保存generation 2在commit 98触发的旧stale原因。独立八窗口复现相同错误。
显式activate/rollback发布新handle后没有协调维护队列，只有自动维护成功分支无条件remove。
后者在释放commit gate后删除，可能删除新generation刚产生的维护请求。不能只在soak忽略该状态。

## 决定与模块设计

新增小型indexes维护状态模块，共用显式激活和回滚；保持set_active_index作为纯handle安装器，
故障fallback不能通过该低层方法清除待重建状态。调用者持有现有commit gate：
耐久catalog成功、目标handle已验证且推进至本次commit后，才检查active descriptor与handle一致、
watermark恰好到当前head，再安装handle并协调队列。fresh目标移除旧项；stale目标保留/重建其真实trigger，
不得把有效旧快照回滚伪装为fresh。失败CAS、构建、WAL失败均不能清队列；幂等重放不做额外状态写入。

PendingRebuild显式绑定generation；启动重建和在线同步均填入catalog对应generation。
同generation/同trigger的重复同步保留进行中任务的身份、attempt和Rebuilding状态，
新generation或新trigger重置为新任务。自动维护只选择到期的RebuildPending项，
锁内取得generation/trigger/attempt票据，build前核对active generation。成功后不再锁外删除队列；
失败只更新仍匹配该票据的任务，不能污染已被人工激活替换的新代。身份均为内存状态，不改持久格式或wire。

票据进一步绑定任务建立时的durable commit作为epoch：回滚可能再次激活相同generation并重现相同trigger，
因此仅generation/trigger/attempt存在ABA歧义。新激活/回滚队列项取本次commit，启动项取恢复head，
在线首次失败取同步commit；同任务重复观察保留epoch。旧任务仍持有票据期间，新的耐久转换必有更大commit，
无需heap token、全局随机数或将metrics计数器用作身份。失败比较同时校验epoch，另加同代回滚ABA负例。

## 验证与边界

先加真实Database反例：两种analytics provider均执行fresh→stale→显式新代激活，
检查健康、typed查询、精确commit、幂等重放，第二次真实业务变更必须重新排队。
拒绝的CAS保持旧任务；激活已过期Ready代和回滚到过期旧代必须继续stale；
重开与backup/restore保持结果/状态。独立任务票据测试覆盖同任务、generation/trigger/attempt漂移。
原自动维护回归和原stale-first-trigger测试必须通过；周期12前缀、完整soak、
65窗口真实模型、严格Clippy与ARM64交叉重新执行，主线冻结源码成绩不移记。

O(1)新增状态检查和一次小队列操作，不增加全库hash、后台线程、模型调用或内存/时间预算。
并发自动维护的完整压力/故障矩阵、物理HDD、原生双架构与长稳仍独立开放。
