# Python/TypeScript Retention读取验证

日期：2026-10-09。先设计f0d28907/ADR-0431，再实现782ed5fe。
本读取单元专项通过，完整原始生产目标未完成，execution_ready=false。
本文下方的Go/Java pending描述属于本轮历史边界；后续ADR-0432已完成
其新增读取与实际daemon重启验收，当前状态见[Go/Java验证](RETENTION_GO_JAVA_VERIFICATION.md)。

## 已交付及范围

Python Client/AsyncClient和TypeScript Client均接入list/get/health固定GET，
严格逻辑DTO、有限请求/响应、排序/过滤/工作/逐页行数及token身份推进验证。
返回续页为不透明字符串，不认证MAC、不隐式重试或全目录收集；空过滤页合法。
Python int与TypeScript bigint均保留u64::MAX，TS不先经过JSON.parse/Number。
整数与字符串/bool严格区分；重复键、未知/缺失字段、浮点/指数、过深/过多节点、
token数组/版本/长度、generation mismatch及超预算响应均失败关闭。

复用既有认证、协议/error envelope、超时、取消和Transport SPI；端点上限在
流读取前收紧，自定义传输返回后在协议/JSON解码前复核。get/health最多2048B。
TS ApiResponse泛型保持原JsonValue默认；旧20端点清单不变。新增固定模块最大
303行，Engine保持1488行。扩展fixture现登记Rust/MCP/Python sync/async/TS，
Go/Java新增读取仍pending，不宣称五语言完整管理面均已交付。

## 冻结候选、失败和实际终态

完整命令、源码/runner SHA、日志、程序身份及8 GiB容量保护位于本分支
target/verification；运行期间保持HEAD/源码/docs冻结，按实际handle终态推进。

1. `adr-0431.sdk-read.hopiCs4S`，782ed5fe，首次环境探针因本机没有
   /usr/bin/time而exit127，04:17:54 UTC实际终态；未运行产品测试。
2. `adr-0431.sdk-read-corrected.jDCvCzGM`，相同源码，改用Bash builtin time，
   handle45097于04:18:56 UTC终态1。Python完整lint/format/mypy、110通过/1
   live跳过、wheel/sdist双构建逐字节恒等和离线安装通过（8.038秒整阶段）。
   TS严格lint/type、外层按6个文件汇报、零生产依赖audit、npm双构建/离线安装
   通过（10.037秒）。直接具名client6通过；额外contract运行因从repo根启动，
   原测试相对cwd的fixture找不到而失败，日志保留；没有产品改动。
3. `adr-0431.sdk-read-completion.y1uKyFYy`，同源码，handle87645，修正启动
   工作目录，只补剩余直接TS：contract3、fetch3、Memory3、Retention11通过，
   live1跳过；不重复Python/打包/client6。root test构建39.95秒，daemon
   Cargo fresh build0.13秒且与前轮SHA相同；实际程序由成功Cargo JSON唯一
   package/name/kind/profile/executable/filenames绑定，inventory核对新入口。
   E2E在沙箱loopback bind被拒，于04:21:03 UTC终态101；不冒充行为失败。
4. `adr-0431.sdk-read-loopback.rXqSMvfe`，经批准本机回环，复用原程序和TS
   编译输出，handle37449。实际Python sync/async及Node到daemon、正常TERM/
   wait/同目录重启/旧cursor409测试1项通过（行为1.13秒），四个外部阶段PASS
   全部记录。随后strict拒绝新测试未使用的Stdio导入，04:57:08 UTC终态101。
5. a5a95c11只删除未使用导入，表达式、副作用、限额、期限、并发、夹具均不变。
   `adr-0431.sdk-read-strict.VtuphAHR`，handle10209，补原root/lib/tests/all-feature
   strict（9.54秒Cargo）、fmt/架构/正式文档/原GCC ARM64 cross（10.88秒Cargo，
   整阶段12.037秒），04:59:07 UTC真实终态0。不因导入style重跑已通过的
   Python/TS/真实daemon，也不将782ed5fe的E2E说成a5a95c11重新执行。

有效覆盖按实际用例记账：Python新57个参数化场景、TS新11个具名测试及真实
进程1项，共69新增；Python原53及TS原15共68相关；合计137个不同测试用例
获得有效成功。Python参数化场景不是57个独立函数；外层TS文件结果不重复
加到具名测试数量。cwd失败中的两个成功和开发中重复执行也不重复加。
两种旧live入口各1跳过，不计覆盖；新的Retention实际服务用例已显式执行。

## 实际E2E与程序归档

三Building代际由真实WAL夹具产生，真实daemon重放；Python同步、异步和TS
各自完成分页/get/health、空过滤仍有token及tenant-owner403。保存各客户端
token后，daemon正常退出并在相同目录重启；三种调用均收到非retryable的
409 RETENTION_CATALOG_CURSOR，health revision仍为3。权限由实际服务端验证，
未使用mock或云服务器。网络timeout5秒、原daemon读写deadline不修改。

实际root test SHA：
`f9a27569dc236b908841ebb3f2caf5cb7730b365fa1a12f0ea3e31a26ec8a753`。
实际daemon SHA：
`e1c063e3436b7ca5f9557e521544bea60b380f482ddc52b1c08e2d5e13ad202a`。
root程序已gzip -1 -n归档到strict目录的actual-e2e-782ed5fe.gz并解压SHA对拍；
daemon同SHA归档复用ADR-0430目录，不重复存储。所有TS实际编译程序SHA保留，
Python源码、解释器/Node版本、环境和原命令均绑定相应候选。

## 制品与剩余门禁

782ed5fe完整SDK检查的wheel/sdist/npm SHA分别为
7547cd5fa881efb0e53099886a36389753acc9e98900a781d999e96b68da071f、
7186ad2d56e252b694ce20e580fb899c6f14be99d381aef9f23f525458cdf63d、
eae5025e42606ac36a7d8dda2c2108c3017db1ea34dd10f03df1ea54d7590c73。
包README更新后，d0140c47在`adr-0431.sdk-package.IrsI3Qsm`只重新执行
两语言双构建/成员校验/逐字节对拍与离线安装，不重复上述行为回归。
实际handle99222于05:06:41 UTC终态0；安装后的wheel与npm均真正调用
get/health/page，验证u64::MAX及2048/2048/32768传输cap。wheel的import路径
必须位于离线安装venv，Node直接从安装包导入，不复用源码模块冒充制品。
最终wheel/sdist/npm SHA分别为
0e1b56fccce8d6ff312b09b4471abc8ab86a211a320c3a65697b4191901107e6、
000ad7c0c16bd842645afe377afcb5ce8d3b0a5deae1a5c3e1bbe2521ea9c6ae、
123f2b85a7756eb7555778c38fc6f9b291f1fac8ce357e2b9abf1baad35cf213。
完整命令/原始输出、实际制品及两次构建都保留；此后仅更新仓库验证文档，
未改变包README/源码/配置等打包输入，不把额外smoke重复加到137用例。

环境为Rust1.98.1、Python3.11.13、Node22.14.0、GCC14.2.0及原musl builder，
jobs2/incremental0，持久ext4 TMPDIR，不用tmpfs或共享Virtual Disk证明HDD。
交叉检查不是原生ARM64或最低Python3.10/Node20运行认证。
本轮没有全workspace L3、production/全SDK矩阵、原生双架构、物理HDD/性能/
fuzz/安全长稳。Go/Java新读取、完整Retention写生命周期、历史常驻预算、
Ready恢复/取消计量、原1ms/Retired间歇根因与最新组合仍开放；分支未合主线。
