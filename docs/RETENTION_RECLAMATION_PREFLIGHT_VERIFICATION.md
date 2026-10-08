# Retired回收与实际WAL前预检验证

- 日期：2026-10-08（日志UTC）
- 先行设计：505f2dfb，ADR-0406；实现4952cbaf；夹具修正先设计584e2169，再实现d2bf9bab
- 状态：新增合同与写前拒绝已验证；后续6d2fc4ae默认3轮通过，旧失败保留；按4147e144计划随本批次合入，新组合L3待验

## 生产变更

Catalog回收拆入独立reclamation模块；generation_batch复用Retired/Failed规范检查，
在复制前拒绝空、零、超过256、重复与倒序，不进行隐式排序。新增借用预检、
只读准备及未知wire字段拒绝。复用完整Retired可打开结构验证，所有成员及摘要
checked运算完成后再一次变更revision，保留历史/绑定，无物理删除或制品hash扫描。

Engine真实integration提交在storage准备与WAL之前校验载荷seq与下一耐久seq，
并借用Catalog预检Retired/Failed两个终态操作；重放在变更前拒绝非规范顺序。
调用方原commit gate与锁顺序不变。没有lease/grace或父预算已完成的宣称：有界
逻辑preflight不是物理回收授权，共享pin/claim、公共控制与完整资源治理仍开放。
新生产模块19/103行，新增测试独立文件均不足3000行；未增加外部依赖或换工具链。

## 实际证据与未掩盖的失败

证据在独立分支target/verification/adr-0406/，含冻结HEAD/完整源码SHA、实际Cargo
JSON程序、命令、日志、介质与阶段/runner终态。所有终态源码和实际程序复核通过。

| 证据 | 实际范围及终态 |
|---|---|
| checked.8vocr4J9 / 4952cbaf | 格式/架构/正式文档及3个实际测试程序编译通过；Catalog48、runtime12通过；Engine原默认Retention39通过/3失败/1显式CPU忽略，08:47:52 UTC阶段及runner101；strict/交叉未执行 |
| targeted.iCwg3B8E / d2bf9bab | 修正夹具后实际Engine两个新增测试通过，12.70秒；随后旧persistent构建用例单独25.30秒失败，08:52:54 UTC阶段及runner101；后续未执行 |
| gates.P0XswsBj / d2bf9bab | 复用同一实际Engine程序，原candidate用例单独1项通过，32.98秒；受影响3个package全目标全特性严格Clippy与原全workspace ARM64交叉通过，08:58:29 UTC终态0；仅补充门禁 |

最终Engine实际程序SHA为
8472a9c220c3caf06ee70b5996b3c9d78c51444d0518834cf789fa6443bcb8af。
Catalog48包含5个新增边界测试，覆盖1/256/257、只读准备/收据一致、后项非法
全批零变更、完整Retired结构破坏、统计溢出、准备后rollback及规范wire。不同
轮次不相加制造更大完成量；首次默认39通过包含原Failed废弃3项的真实耐久/
checkpoint/tail/reopen/backup合同，不是完整模块通过。

新增真实写入用例逐项确认WAL head、storage head、Catalog全记录/摘要、审计/
outbox/幂等内容以及数据库真实文件名/内容摘要不变；非法请求未占用同key，
随后正确请求成功提交并实际重开恢复墓碑。fixture.bin是已有Catalog耐久测试
制品，不是有效paged runtime；原激活后的围栏保留，先关闭/reopen后继续耐久
Catalog操作，不删除readiness断言或修改生产围栏。重放反例证明倒序与seq漂移
在任何Catalog变更前拒绝。

## 原期限失败仍开放

首次新增fixture在既有围栏处失败，已按先行设计修正，新两个测试通过。另两个
旧默认用例在原10秒I/O期限失败；candidate后续单独通过不覆盖默认并发失败。
旧persistent单独仍在publish_and_open触发IO_OPERATION_DEADLINE，因此不能仅
归因为测试并发。该轮profile约2.184 ms，耗尽publish累计1.865916689秒，正常
publish-open失败累计10.593107263秒/原期限余量0；实际159次data/248次metadata，
read96378/write5220字节。阶段wall/字节不足以确定fsync、介质或负载根因，下一步
定位实际阻塞I/O并先设计优化，不能延长10秒、删耗尽反例、降低默认并发或cap。

沿用Rust1.98.1、GCC14.2.0/原musl、jobs2、持久ext4 TMPDIR及8 GiB保护；Virtual
Disk不等于物理HDD，交叉不等于原生ARM64。本次没有完整workspace测试、production
构建、全SDK/E2E或30对CPU重复，不以补充通过关闭模块失败。受测ff9cc1b8主线
整链08:28:35 UTC终态0，不含此分支新实现。公开生命周期、shared lease、恢复/
历史预算/verified-prefix、有界隔离树、全部真实模型/性能/双原生/HDD/安全与
长稳门禁继续开放，完整产品execution_ready=false。

## 后续同批模块验证

ADR-0407按先行设计去重成功清理/安装的冗余sync，6d2fc4ae默认Retention共3轮
各42通过/1CPU忽略，包含本功能两个新测试及原Failed耐久3项。完整实际消费者
41项及相关组件/故障/严格/交叉通过，见[耐久I/O验证](RETENTION_DURABILITY_IO_VERIFICATION.md)。
原Catalog48仍绑定4952cbaf未变的Catalog代码，不移记为新整链；原两轮Engine
失败、旧单独期限失败不抹除。新通过不证明根因修复或公开控制/lease/物理回收完成。
