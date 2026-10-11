# Go/Java保留代际规划与终态验证

- 日期：2026-10-11；先行设计及旧缺失反例d96be119
- 实施11876b3c；夹具修正f0ff7e9a；最终受测f700d709433b2129aade37f5353fabb0cf6f7d72
- 本功能相关L1/L2通过；未合主线/未发布，execution_ready=false
- [设计](adr/0466-go-java-retention-reclamation.md)、[使用指南](RETENTION_GO_JAVA_RECLAMATION.md)

## 实现及去重范围

839不同合同通过（102新/737相关），L1重复和race不累加。postflight.json
逐项记录身份；原Go live service跳过1项不算通过。root编译820项而只执行
本轮五项；closed ignored清单22项的核验不等于完整22项运行。

| 范围 | 不同通过 | 新增 |
| --- | ---: | ---: |
| Go全SDK叶合同 | 223 | 39 |
| Java命名586及实际TLS四合同 | 590 | 61 |
| closed门禁工具 | 21 | 1 |
| 实际普通daemon进程 | 5 | 1 |

Go新增三helper及WithOptions、显式策略/有限默认、有界集合与标量私有快照、
完整规范参数JSON/atomic失败解码。Java每helper两个入口、final不可变模型、
防御性集合与unmodifiable响应、完整toJson/fromJson。两语言u64保持精确，
无新运行时依赖、无隐藏重试/排序/去重/刷新CAS。模型/命令/持久化/plan与
terminal解析独立文件；共通key/trace/limits复用旧校验。Java原2048证明帽
不改，新显式cap路径允许131072规划页，仍先ASCII hex语法预检再exact parser。

新合同验证固定路径/原key/options、完整默认请求、精确MAX u64与持久化、
非法集合/CAS/grace/预算/续页/timeout零交换、未知/缺失/转义重复/浮点/越界/
非法UTF8与hex、响应帽先于成功/错误解析、原错误脱敏/详情/取消/一次交换。
规划校验policy、行序/扫描帽/冻结head/revision/epoch及token前进，生命周期/
grace；终态校验完整原集合/收据、fresh/replay进展、checked计数/零隔离字节。
Go传输后调用方改原slice/标量不影响解析，续页私有复制；不支持快照准备时
数据竞争。Java集合改动不影响原请求，输出不可修改。

## 实际集成与环境

新链准备Retired1/2、Active3、有绑定Failed4/5和无绑定Failed6/7。Go/Java
分别fresh两操作，完整请求/原key/收据耐久写盘，互用对方文件精确重放；
TERM后保留原commit/trace及null progress，旧规划token409。权限403、完整
分页/冻结head、原key参数漂移409通过；只增加四个commit/audit且subject/action
正确。所有重放/拒绝不增WAL/audit，Active3不变，原库最终verify通过。
并行全成功不是oracle，未改变原锁、业务期限/帽/并发或样本。

另实际执行原Go/Java管理写、switch、scrub及Java core四链，覆盖共通校验
直接消费者。Go vet/race通过；Java全部--release8/-Xlint:all/-Werror与class
major52通过，原真实Socket/HTTPS/TLS正负/阻塞写取消均通过。实际Java运行时
17.0.16，major52不是原生Java8运行证据。

Rust1.98.1、原GCC14.2.0及原ARM64 cross、jobs2/incremental0；持久ext4
TMPDIR和8GiB容量保护。未清盘/上云/修改main用户.gitignore，其SHA256仍为
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。
共享Virtual Disk/ext4不能冒充物理HDD，交叉不是ARM64原生认证。

## 失败、终态和成本

原始证据在本worktree target/verification/，保留完整source/runner/SDK/普通
产品/Engine SHA、源码差异、gzip/tgz及逐stage输入/输出/时间，运行期间冻结。

- adr-0466-red：handle13884，00:07:32 UTC终态0；Go/Java实际因缺Plan方法退出1，Java strict编译成功。
- adr-0466-l1：handle78032终态1；Go纯空白夹具在标准库先报语法错误，Java旧equal(null,...)工具NPE，未放宽产品校验。
- adr-0466-l1-fix：handle54173，00:19:20 UTC终态0；只修有效超大JSON夹具与nullable断言，两语言新合同通过。
- adr-0466-l2：handle48170，00:22:50 UTC终态1；Go httptest本机listen遭沙箱拒绝，原format已通过。
- adr-0466-l2-resume：获准本机回环，handle26232，00:25:13 UTC终态0；从失败go-test续跑，不覆盖原日志，完成两SDK/工具/root strict/default/编译/inventory/原cross/static。
- 同目录e2e.sh：handle95198，00:26:49 UTC终态0；五条实际链及各精确结果核验；postflight.json去重839并排除跳过/编译/重复。

L2恢复主链119秒；Go实际test0.168秒、race单列，Java全链约12秒（含编译/
TLS），root strict约12秒/default约10秒、测试编译41.62秒、原cross约11秒。
E2E整链17秒，新链harness2.78秒；审批等待与编译/执行分开。没有全开发时间
账本，不声明测试占比、数据库吞吐提升或正式性能SLA。

测试Engine SHA256 ab3730666346448fa404ee3f51249b7d6968dfe2ae8a49d39b3345976aa408b6。
普通daemon cecf61782d72bc0d892a46c805f598db8dca30acbba67352accda5b8a3e232e4，
普通MCP cb7012956dee40811176fca1a4a920b6e1b9757a5188dab9262fe72942aef902。
普通产品来自c02c5be2 source-bound dev正常特性构建，生产目录/Cargo/工具链
diff为空（只排除cfg(test)），SHA核实后复用；本轮不运行MCP。不冒用旧SDK，
所有Go程序/Java classes本轮重建并归档。后续仅说明文档更新，不进入Python/
TS包，不重复其制品或运行；Go/Java本轮不宣称发布制品/SBOM/签名完成。

三个helper现覆盖五SDK/MCP，仍不是完整管理面或产品生产认证。独立公开
catch-up、历史paged慢尾根因、稳定全22/production/全SDK L3、全部N、双原生/
物理HDD/真实模型/长稳/安全仍开放；未合主线/发布，execution_ready=false。
