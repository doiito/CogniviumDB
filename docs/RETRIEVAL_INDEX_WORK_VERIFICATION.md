# 检索共享索引工作预算验证

日期：2026-10-06。状态：Partial；实现已在独立分支，未合入主线，完整门禁未关闭。

## 原因与设计顺序

ADR-0377设计提交163a8573，双profile身份细化92f4569b，测试模块拆分设计44d47045，
随后35319817实现公开max_index_work、请求独占共享账本、四通道接线、计划共用请求工厂、
OpenAPI/Python同步异步/TypeScript/MCP合同及测试模块拆分。

原ADR-0376真实65窗口在head 191的预算拒绝并非模型内存：结果100被换算为全文/向量工作200，
而计划272个最大Claim对应256个质心，粗筛已超额。新字段默认1,000,000、上限100,000,000；
计划入口直接使用原有max_query_scan_rows，不增加workload、内存、I/O或期限配额。
production-complete@1.2及core-durable@1.1拒绝旧工作负载身份，数据库format 1.3不变。

## 反例与专项

日志根：开发工作树target/verification/adr-0377/，不覆盖adr-0376失败现场。

- before.log、before-recheck.log为新增测试的指标字段编译错误；改为公开queries_total后，
  before-public-metrics.log在旧产品实现上两项真实HTTP测试均失败（0.84秒）：
  零预算被忽略返回200，以及显式足量预算仍返回BUDGET_EXCEEDED降级。
- retrieval.log为稀疏搜索闭包错误类型编译问题，修正后retrieval-recheck.log的9项检索测试通过；
  retrieval-final.log进一步通过全文已消费工作后256质心也不得重置额度的HTTP检查（9项，1.09秒）。
  同一HTTP测试验证200/256拒绝、足量预算真实量化页/字节前进、generation 2及相同权威事实；
  非法零/超界/负数/小数/null拒绝且queries_total不增加，合法最小/最大额度可用。
- 共享账本测试覆盖刚好耗尽、差1、失败后不返还工作、跨阶段保留剩余额度、I/O失败及过期期限。
- plan-budget.log：原workload声明的1/4,096/100,000,000扫描额度独立映射，结果始终25；零预算拒绝。
- python-sdk.log：lint/严格类型、14通过/1跳过、两次产物一致及离线安装通过；跳过的live测试不是E2E通过。
- typescript-sdk.log最初因本分支无依赖目录停止；复制主线既有依赖后，新增测试对body()接口的调用
  及null收窄问题分别由lint/类型检查拒绝；typescript-sdk-final.log的lint/编译、测试、
  可复现产物和离线安装通过。没有以略过检查代替修正。
- mcp.log：16项单元、12项协议测试通过，1项性能测试显式忽略；新增发现schema和adapter请求透传，
  不声称本次已验证真实服务MCP E2E。
- 架构首次因engine/tests.rs为3,008行拒绝。按先行设计迁移七项持久索引测试后，
  父模块2,038行、子模块973行、共享预算72行、HTTP回归174行；格式/架构/正式文档检查通过。

上述专项发生在提交前受控工作树；35319817提交后按source.txt冻结完整重验，dirty.txt保留原有:memory:.ses。
run-gates.sh依次执行主库、全workspace严格Clippy、真实65窗口、全soak、固定GCC ARM64交叉及静态门禁。
主库494项/0失败/5忽略通过（85.03秒），全workspace严格Clippy通过（22.82秒）。
首轮真实65窗口在0秒因验证脚本未建立新的持久测试根而拒绝，未进入业务执行；
补建该明确测试目录后，同一产品源码通过run-continuation.sh续验，日志另存recheck/，旧失败保留。
续验于11:57:24 UTC退出101（191.02秒）：已越过head 191，完成第32/33窗口检查及恢复，
但第64窗口head 1495的第二次稀疏generation构建超时。失败现场为real-model/.tmpgTfAx7，
父池峰值3,608,076,398 B低于4,294,967,296 B，profile_rejections=0、build_rejections=1。
这些是逻辑预留计数，不是RSS或具体超时阶段证明；不据此提高60秒generation期限。
后续全soak/ARM64交叉未由该顺序链执行。独立soak-independent.log为66通过/0失败/2忽略（200.92秒），
arm64-cross-independent.log固定GCC 14.2.0交叉检查通过（24.07秒）；均不代表真实模型失败链转为通过。
stages.log仅按终态记录通过；尚未结束不推定通过。

## 开放边界

真实两轮、全workspace/production/SDK/ABI/E2E新组合仍须重验，主线75d95455成绩不转记本分支。
权威数据过滤/历史与错误回退/最终融合尚非max_index_work的计费全集；此字段不是整个请求CPU、
内存、I/O或时间总上限。原通道错误策略未变，正确fallback结果不能代替物理索引扫描通过。
O(1)账本不新增锁/线程/堆对象，但尚无该变更的独立production时延/RSS证明，不宣称加速。
原生ARM64/双向制品、物理HDD、中文与领域模型质量、长稳及完整profile其余操作仍开放。

## 下一步性能诊断

代码审查确认当前generation source逐Claim调用embed，而在线mutation已使用有界embed_batch；
外部build错误又被映射成通用Deadline，现有日志不能区分源推理、外排归并、制品验证/发布。
下一步先补充失败时的阶段、累计记录/调用次数和阶段时长等固定大小诊断，不记录正文、向量或密钥；
在保留的before-sparse-build-64快照副本上复现，保留60秒及既有4 GiB父预算。
只有测量支持后才确定受父预算约束的流式批推理或精确身份绑定的已有稀疏值复用方案；
任何批量方案必须计入输入、输出及模型scratch共存峰值，不能把批量上限直接当作可用内存。
第二轮完成、六个稀疏已提交前缀、第二轮重开/备份恢复尚未执行完，不计为通过。
