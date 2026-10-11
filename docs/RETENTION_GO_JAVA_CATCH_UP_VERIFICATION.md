# Go/Java追平会话验证

- 日期：2026-10-11；先行设计及旧surface98801c37，实施ef921a4a
- 原测试夹具ab40ff10/2dd00706，真实消费者aa873e69，模块候选def99a89
- E2E仅观察权限夹具修正becbaba4；本客户端单元通过，完整产品未验收/发布
- [设计](adr/0473-go-java-retention-catch-up.md)、[使用](RETENTION_GO_JAVA_CATCH_UP.md)

## 实际范围与计数

1045不同通过（203新增/842相关）：Go272叶合同（49新）、Java738命名
加4实际TLS共742（152新）、工具25（1新）、普通daemon六进程链（1新）。
Go父test/race/L1重复不加数，live skip1不计，六个无测试cmd包不是通过合同；
root编译874不是执行874，closed inventory26只实际运行相关六项。

两个SDK七helper/显式options、固定POST/body/key、MAX u64、有限limits、
快照/复制CAS及诊断脱敏、完整初始prepare参数持久化/atomic失败恢复通过。
未知/缺失/重复/转义重复/坏数字/溢出、观察水位/加法溢出/资源帽/token
漂移、Active刷新/释放false/CAS等于收据目标拒绝；原错误/单次timeout/
取消/传输失败、4096接受/4097拒绝、更小客户端帽/零网络拒绝均验证。
累计500commits/tail1接受，未错误地套用最终suffix帽。原switch/scrub/
terminal共通limits/transport消费者随完整模块验证，未重复其他SDK。

新真实链为Go prepare/同head观察/权限403/foreign404，Java实际注册suffix/
advance/activate1，再Go跨进程observe/advance/activate2、准备Retired1，
Java rollback1/Active refresh/取消释放并留下有限会话。仅新增一个注册和
三个切换commit，三个切换审计原subject/commit正确；健康只读身份独立。
TERM后Go和Java各验证旧session404，用原三个key/完整初始limits/CAS/
generation确认相同commit/trace，审计逐字节不增，均能新prepare/cancel。
最终原库head+4、verify通过。0600文件仅为短期私有测试IPC，不是持久lease。
原管理write/switch/scrub/Java core/terminal五条直接消费者也实际通过。

## 原失败与精确续跑

原反例handle41103：默认ccache在沙箱只读，Go未进入行为；Java实际缺
catchUpRetentionGeneration退出1。一次补跑因cwd下TMPDIR拼接错误未启动
Go，随后指定GCC14.2.0、项目根绝对缓存/临时目录，handle4218真实缺方法
退出1；不将构建/目录错误当行为反例。旧源码98801c37，原输出保留。

L1 handle12659于04:02:19 UTC终态1：Go七路径中两个旧收据模型无JSON
tag导致测试比对字段名错误；超大纯空白在标准库先报语法错误，未进入
目标Unmarshal。仅修测试为显式收据字段和有效超大JSON，handle91678精确
Go失败/新增target通过，随后Java测试编译123，于04:03:20 UTC终态。
Java新测试误引私有client辅助、继承counter遮蔽以及equal(null,...)NPE均
修测试，不放宽产品；原失败/编译输出保留，局部Java151通过后新增默认
包装/4096边界，最终完整L2全部152新合同通过。Go其余原成功合同未为
中间夹具修改重跑；最终稳定模块验收仅一次。

handle56680于04:10:38 UTC终态0：完整Go test/vet/race、Java release8/
strict/major52/全部合同和本机TLS、工具、root strict/default/cfg(test)编译/
原ARM cross/架构/正式文档/格式、closed26及普通产品身份核验通过。
首E2E handle96764于04:11:00 UTC终态101：新链Go→Java→Go已通过，Java
refresh前用仅manage身份读health正确返回403。becbaba4只改测试观察客户端
为read-key，未给manager加权限、未改产品。保存原终态后，handle36497于
04:13:17 UTC终态0：仅重编译该Java live class，重测失败新链和未执行五链。
未重编译Engine/Go/daemon或重复模块/全26/其他语言/原生Retention矩阵。

## 身份、环境与成本

worktree的`target/verification/adr-0473-*`保留source/runner/命令/stdout/
stderr/SHA与原归档。def99a89模块/源程序冻结至实际终态；becbaba4仅单个
Java测试差异证明为空补集，独立classes复制/编译/SHA/tgz，原制品不覆盖。
源码生产差异为空，复用0472已核验的完整普通Cargo产品流及SHA，不重建
未变daemon。本轮MCP只核对产品身份，未执行新MCP行为。

Engine SHA256 `39d0e047af8d986c02d3570aff3d144daad1f857320cd4128d87e8322612f009`；
普通daemon `e2f8a92679833d9deb147091710cb7d9c5f51cc278e732a608579cc5f7096502`，
普通MCP `8ed26b91c2a2eec82d014eabe607fca809c143c15567a3124d2de769b3511864`。
普通产品dev正常特性，不是production profile；本轮不宣称SDK发布制品/
SBOM/签名完成。Rust1.98.1、Go1.24.2、Java17.0.16（输出major52）、指定
GCC/原ARM cross、jobs2/incremental0、持久ext4/8GiB guard。交叉不是原生
ARM64执行，共享Virtual Disk/ext4不能冒充物理HDD；未上云或专门清盘。
用户main .gitignore原SHA不变；本轮误生成SDK内缓存已从未推送提交索引
移出并加SDK局部ignore，磁盘文件未删除，不改用户main .gitignore。

L2 04:08:15～04:10:38为143秒；Go test含guard2.036秒，race另计；Java
整模块/编译/TLS15.038秒，root编译43.08秒/含guard44.042秒，cross13.037秒。
E2E恢复包含复制/单class编译/六链与结果门禁47秒，新链harness4.31秒。
审批等待、编译和执行分开，不据此推断总测试占比或数据库性能提升。

文档候选b9a6deef收尾handle87104于04:18:00 UTC终态0：独立ledger逐个
实际命名结果去重1045（含独立TLS四份stdout及六精确harness结果），复核
源码行为无差异、正式文档/架构/diff与原程序/SDK SHA；制品归档和ledger
SHA在`adr-0473-postflight/artifacts.sha256`。仅文档变化不重复SDK模块或
E2E，也不将日志清单核验计为新合同或全产品生产验收。

五SDK/MCP本组七入口现已接齐，但原native两期限失败/历史paged慢尾根因、
稳定全26/全SDK/workspace/production L3及全部N、双原生/互换/真实模型/
质量/物理HDD/30对性能/RSS/P99/安全/长稳仍开放。未合主线或发布，
execution_ready=false，原完整生产目标不缩减；下一步推进未关闭原生失败
与稳定批次集成，不能以本客户端单元通过替代全产品生产认证。
