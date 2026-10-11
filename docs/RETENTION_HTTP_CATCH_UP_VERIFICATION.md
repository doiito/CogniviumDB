# Retention HTTP追平验证与开放失败

- 日期：2026-10-11；状态：HTTP功能已实现，关联L2未完全通过
- 先行设计及七路真实404反例：a06613e4；实现ad2ce5fb
- 完整关联受测0b5e5a51aac8f84c0c08726ff1feac1a0756cdd7
- 最终显式签名及普通产品受测e8ca600ea50c4cfb455cfafe63ade2b5b1afacbf
- [设计](adr/0468-bounded-http-retention-catch-up-sessions.md)、[使用指南](RETENTION_HTTP_CATCH_UP.md)

## 实现和实际结果

七个POST入口实现真实准备/status/advance、prepared激活/回滚、Active刷新和
取消。固定单槽Manager、单元素channel、Database-owning blocking worker
分别模块化；借用型native handle仅在worker栈内，不使用unsafe/self-reference
或另建无界permit池。Engine只新增crate内scope摘要读取；原生算法、格式、
Integration类型和提交/恢复语义不变。所有源文件仍小于3000行。

380不同合同通过（25新/355相关），**另有1项相关回归失败开放**。这不是
380/380验收成功。重复L1/最终19项不再加数；root编译864项不等于执行全部。
29个ignored不计；closed HTTP进程清单23，只实际运行相关4条，非全部23。
内部WAL/进程场景不再加到合同数。精确身份见postflight.json。

| 范围 | 不同通过 | 失败 |
| --- | ---: | ---: |
| 默认并发Engine Retention | 192 | 1 |
| Recovery / checkpoint recovery | 13 / 2 | 0 |
| Backup / artifact reclamation / artifact retention | 2 / 19 / 1 | 0 |
| 完整Retention HTTP单元 | 91 | 0 |
| control-api DTO / 调度工具 | 34 / 22 | 0 |
| 当前普通daemon新会话与原build/switch/scrub | 4 | 0 |

新增20 HTTP合同覆盖真实读lease/父费/共享permit、Ready/Retired/Active、同
head零新增I/O、业务suffix及累计观察、原key确认、no-WAL刷新、所有七路
授权在UnreadBody之前、严格token/JSON/escaped duplicate/CAS、query/key/
content-type拒绝、subject/context/Router隔离、readonly、目标漂移、尾部帽、
真实物理尾字节损坏、响应clone费用、到期/Router Drop/HTTP abort、真实
blocking queue和原deadline、执行中取消等待及不撤销耐久提交。

3个新DTO合同验证固定16字节ID/32小写hex/Debug脱敏、闭合后续请求和精确
MAX u64/显式CAS。原response最大值合同同时验证完整session envelope仍
小于4096帽。新工具合同绑定第23个真实daemon入口，不替换原22项。

新HTTP消费者2角色×10真实WAL切点×Error/Panic=40场，全部验证fence、
候选/费用释放、真实重开和原key同commit/trace确认。相关原native warm40、
prepared66及cold66独立Exit/TERM/KILL场景也实际执行成功；对应上层一个
合同的内部场景不能另算case。新daemon E2E从HTTP register/build开始，
持候选时制造真实Integration suffix，再两代激活/回滚、Active刷新/取消、
权限/重复字段/准确三笔switch审计、默认30秒会话仍live时TERM、重启旧
token404与普通入口原key确认。四个E2E均逐项核验实际非跳过harness。

## 未关闭的关联失败

原默认并发Retention193项出现：
`engine::retention_control::build::tests::deadline::real_register_fail_and_ready_expiry_after_storage_prepare_is_before_wal_and_retryable`。

register、fail两段已输出真实POST_STORAGE_PREPARE和原key重试成功；build
线程在deadline.rs:36返回了不符合DeadlineExceeded断言的错误，随后观察者
在:41等待真实storage-prepared边界30秒超时。首日志没有实际错误变体/code/
失败progress，所以既不能断言只是测试夹具，也不能认定只是负载或某个I/O
映射。原caller5秒、request30秒、全部输入/资源帽/默认并发保持，没有改成
任意Err或延长期限。0467旧候选曾通过不能覆盖本次失败。

失败原件保留，不重新执行同候选全193挑绿；仅从未执行阶段续跑相关模块。
后续[诊断设计](adr/0469-retention-prepared-deadline-reachability-diagnostic.md)
先补测试侧阶段/原类型码/progress与真实边界到达信息，再根据证据修复。
历史paged两期限慢尾另保持开放，不能混为同一已知根因。

0469现已实施并执行，见[后续诊断](RETENTION_PREPARED_DEADLINE_DIAGNOSTIC.md)：
只改测试，L1与原失败隔离通过；一次原默认并发组合195通过/1失败/5ignored。
原prepared期限用例本轮未复现，但另一个runtime持久化构建在原10秒期限下
publish-open返回PAGED_RETENTION_BUILD_CLEANUP/IO_OPERATION_DEADLINE，阶段
11.823680301秒。两条不同失败都不关闭，不覆盖本记录380通过加1失败的
历史终态；当前相关L2仍未全绿，后续按具体阶段进一步归因。

## 身份、门禁和失败保留

首L1一个调度夹具错误：缓存记录不会触发它预期的metadata队列，14通过/
1失败；改为真实Integration storage-prepared暂停，验证取消等待及原key
确认。扩展测试一次私有fixture引用编译失败；两次response断言分别遗漏
动态实际容量和共通owner费用，修正断言不改变生产计费。最后一轮L1的
响应/WAL40/工具通过；strict因固定chunks写法失败后只修等价as_chunks，
重新执行受影响strict/DTO及编译。全部原终态保留。

关联链后续architecture因无法静态识别宏生成的activate签名失败。最终六
函数显式写出原签名，独立脚本证明与原宏展开逐token等价（只忽略空白），
其余tracked source完全相同。复用未变消费者证据；只重编译当前Engine/
普通产品、执行19个局部非WAL合同和strict/default/原cross/static，不重跑
已通过native矩阵/旧HTTP91或全workspace/production/全SDK。最后新旧四
E2E实际运行当前普通产品，不以旧产品代替。

- Engine测试SHA256：ebffddcc350c5400168b16b563e36ae855817b10219d322011b1b21d0f8d97ca
- 普通daemon：e2f8a92679833d9deb147091710cb7d9c5f51cc278e732a608579cc5f7096502
- 普通MCP：91b47bc27ea9bbb1a6f0139d0f7807247c1a1d1d7190d3776047f7f8569b17f7
- postflight.json：62abe6ce1b50a3668b351bc08ea7939001fcb3faa4499b0fe6f1dd8543c2d7c7

普通dev产品确认未启用fault-injection/hdd-benchmark/fuzzing；本次只运行
daemon，没有声称运行MCP追平。Rust1.98.1、原GCC14.2.0/ARM64 cross、
jobs2/incremental0、持久ext4和8GiB保护；HEAD/source/docs/runner运行期间
冻结，Engine/产品gzip与命令/摘要保留。OpenAPI验证唯一YAML key、全部
本地ref、七POST/action/key合同、六DTO字段集合及闭合/MAX u64示例；
JSON重复及lexical浮点拒绝由真实Rust测试证明，非schema验证的替代。

证据在本worktree target/verification：

- adr-0468-red：旧七路实际404，预期cargo101，runner终态0。
- adr-0468-l1 / l1-fix / l1-fix2 / l1-fix3 / l1-fix4：原失败和逐项收敛，终态101保留。
- adr-0468-l1-strict：handle92542，01:42:55 UTC终态0。
- adr-0468-l2/run.sh：handle12993，01:46:12 UTC终态101，192通过/1失败。
- 同目录resume.sh：handle45837，01:50:22 UTC终态1，未执行段续跑后遇签名架构失败。
- adr-0468-final/run.sh：handle10159，01:56:23 UTC终态0，仅最终局部/剩余检查，不覆盖原失败。
- 同目录e2e.sh：获准本机回环，handle59716，02:00:46 UTC终态0，四条实际链。

原并发Retention harness185.26秒、HTTP43.73秒；最终strict15秒、Engine
编译45秒、ordinary产品构建34秒；E2E链10秒（含guard/结果核验），审批
等待单列。这不是全开发时间账本，不推断测试占比或吞吐/P99改善。

未专门清盘/上云/改main用户.gitignore，后者SHA仍
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。
共享Virtual Disk/ext4不是物理HDD，cross不是原生ARM64。构建期限失败、
五SDK/MCP追平、目录性能/长稳预检、全23/全SDK/production稳定L3及双原生/
互换/HDD/真实模型/30对性能/长稳/安全等全部N开放；未合主线/发布，
execution_ready=false。此后仅文档变更不重跑完整行为链。
