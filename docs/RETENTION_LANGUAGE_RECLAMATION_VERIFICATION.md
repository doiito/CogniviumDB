# Python与TypeScript保留代际终态专项验证

- 日期：2026-10-11；先行设计686ea0be，旧缺失反例852db9af
- 实现6cc2ccc8；最终受测0de7352dd08cbd1c7529eca2b2cbd44e6cee2e10
- 状态：本客户端单元相关L1/L2通过；完整产品仍未验收/未发布
- [设计](adr/0465-python-typescript-retention-reclamation.md)、[使用](RETENTION_LANGUAGE_RECLAMATION.md)

## 实际范围与去重

378不同合同通过（49新/329相关），L1与全模块重复执行只计一次。Python
collect-only仅补齐身份清单，不作为实际执行；实际通过以冻结全模块终态为准。

| 范围 | 不同通过 | 新增 | 实际内容 |
| --- | ---: | ---: | --- |
| Python | 283 | 36 | sync/async相同合同、旧各模块；包括surface2/新行为34 |
| TypeScript | 71 | 11 | surface1/新行为10、旧各模块、实际HTTP transport |
| 门禁工具 | 20 | 1 | 同一daemon/冻结SDK/显式Python与Node绑定，closed清单 |
| 真实普通产品进程 | 4 | 1 | 新三语言终态，旧Python/TS管理写、switch、scrub |

Python live service1与TS live production service1因环境缺失跳过，不计通过。
root只编译并实际执行以上4条；819个root编译清单、21项ignored inventory
核验和ARM64 cross均不当作相应实际执行。未重跑不受影响的Rust/MCP模块、
整个workspace运行、全部21项、production或全SDK组合。

## 校验与真实流程

共通限额、原token结构、key/trace/timeout校验复用；新模型/命令与持久化/
plan parser/terminal parser独立。新实现各文件30～152行，源文件全局3000
行硬门禁通过。两Client仅接线，TS首次await前完整closed own-data快照，
getter/未知/符号/继承/稀疏/扩展数组零网络拒绝，嵌套后修改不漂移。

共享golden精确u64、完整默认请求/路径/原key、独立业务deadline与有限timeout、
全量规范参数持久化、重复/未知/遗漏/浮点/溢出、解析前响应帽及原错误分类
通过。规划验证policy/行序/页与扫描帽、冻结head/revision/epoch/token进展及
生命周期/grace；终态验证原集合/operation/state/commit/trace、fresh必须
Some与replay必须null、checked总量/Failed无绑定/零隔离bytes规则。

真实普通daemon上准备Retired1..3、Active4、三有绑定及三无绑定Failed。
Python sync/async和TS轮流fresh，各自两项终态严格保存完整参数/原key/原receipt；
互相重放原操作而非猜新CAS。权限403、完整分页与冻结head、参数漂移409、
跨客户端确认、TERM后原收据/null进展及旧token409通过。恰好六个新增提交/
审计且subject/action正确；所有拒绝及重放无额外WAL/audit，Active4不变，
最后原库verify通过。未改原预算/期限/默认并发/building帽或样本数量。

## 失败、终态及成本

原始证据位于本worktree的target/verification/，包括完整source/runner/
普通产品/Engine/SDK程序哈希、gzip/tgz、source diff和逐stage命令/时间：

- adr-0465-red：handle8985终态0，Python两Client缺失及TS缺失实际预期失败；
- adr-0465-l1：handle69450终态1；Python24通过/6错误信封夹具失败，TS测试类型编译失败；
- adr-0465-l1-resume：handle80020终态1；Python30通过，TS编译通过但golden根对象原型断言失败；工具直接诊断明确原型差异，不伪称另有raw日志；
- adr-0465-converge：handle11679终态1；新TS10实际行为通过，测试回调/类型/lint尚未收敛；
- adr-0465-strict：handle94974终态0，两SDK严格检查通过；
- adr-0465-l2：handle87461于23:51:02 UTC终态0，两SDK全模块/可复现包/离线安装、工具、root严格/default、原cross及静态通过；
- 同目录e2e.sh：handle64362于23:56:07 UTC终态0，4条实际链及精确结果核验通过；postflight.json记录378去重身份及排除项。

Python错误信封夹具/TS类型和原型问题只改测试，不改变生产错误分类或JSON
codec。最终postflight首次collect-only受pytest双quiet配置影响，只得到按文件
聚合而非身份，断言失败；显式清空addopts后仅重新收集，实际测试没有重跑。
失败留存，不挑绿、不重复相加。

L2主链23:48:08～23:51:02为174秒；两SDK约19/20秒（含严格、构建及离线
smoke），实际Python测试1.38秒/TS0.1304秒。root测试编译44.78秒，root
strict20.51秒、原cross14.17秒。E2E整链18秒，新链harness3.81秒、旧write
2.04/switch2.70/scrub2.07秒。审批等待不算编译/测试耗时；没有全程开发
时间账本，不宣称测试占比已量化或产品性能改善。

## 程序、环境与未完成边界

测试Engine SHA256 bcb0217ffb4ad5e3e578c0b0fc1cd16d458cf45b80be47539869a6ea05d27622。
普通daemon cecf61782d72bc0d892a46c805f598db8dca30acbba67352accda5b8a3e232e4，
普通MCP cb7012956dee40811176fca1a4a920b6e1b9757a5188dab9262fe72942aef902。
本单元不运行MCP。普通产品来自c02c5be2 source-bound dev正常特性构建；
生产src/crates/Cargo/工具链差异为空（排除cfg(test)目录），SHA复核后复用。
SDK代码有实质变化，已全模块重测，不冒用旧客户端成功。
随后README进入包内容，e5b752a7只重验架构/正式文档/空白、两次最终制品构建
及离线新surface/精确u64持久化smoke，不重复SDK运行或重编译Engine。
adr-0465-docs的handle84751退出226：Python两制品/安装/smoke与TS两次打包
均通过，npm安装因默认用户缓存只读EROFS失败。保留原日志及所有原制品，
resume.sh按现有规范显式项目缓存，只续未完成安装/TS smoke并核实Python
实际来自新venv；handle43171于00:03:10 UTC终态0，未写用户缓存或联网。
源码diff证明0de7352d后的程序/测试/产品runner未变；最终本段证据文档不进入
SDK包，包内README及程序未再改变。packages.sha256保留最终身份：
Python wheel ed8cdb56a8fb829719c8cb273e93fdd3a05559ed2a634013a8c99224f1e5e27d，
sdist 11dec9762901dd97113f0023a7839c700c759a8cda7d362ae7dd8a577ff806be，
TS 602a7f0964af983040a226f2776c907a1ed32e279c91396f43b02816ecc45758。

Rust1.98.1、GCC14.2.0/原ARM64交叉链，jobs2/incremental0，ext4持久TMPDIR、
8GiB容量保护，未清盘/上云/修改main用户.gitignore。交叉不是ARM64原生，
共享Virtual Disk不是物理HDD性能证明。Python构建环境出现两次bdist_wheel
entry-point警告，但可复现制品比较与实际离线安装均终态0，不隐藏警告。

本记录保留0465当轮21项清单及四链实测；后续0466已补齐Go/Java三个helper，
见[后续验证](RETENTION_GO_JAVA_RECLAMATION_VERIFICATION.md)，inventory现22。
独立公开catch-up、原paged慢尾根因、稳定完整22项L3/production和全部N仍
开放；未合主线/未发布，execution_ready=false。
