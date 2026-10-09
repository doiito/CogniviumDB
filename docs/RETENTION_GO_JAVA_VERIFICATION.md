# Go/Java Retention读取验证

日期：2026-10-09。先提交5b2d5b81/ADR-0432，再实现9b46ee9d，
最后c277b38a只加Java token编码前长度预检及SDK反例；Rust输入未变。
本读取单元专项通过，完整原始生产目标未完成，execution_ready=false。

## 交付范围

Go与Java均提供固定GET list/get/health、严格闭合DTO及不透明字符串续页。
Go uint64/nullable指针、Java BigInteger/nullable字段保留u64::MAX；
Java请求/响应immutable，rows防御性复制且不可修改；Go在I/O前复制请求值。
原20端点与低层JSON行为保留，Java旧parse的数字字符串合同未改，
新exact模式直接解析整数，不经有符号long/double。

共通网络执行器采用min(config,operation)，get/health cap2048、list遵循
maximum_output_bytes；声明长度和未知长度流都受控，Go不消费超过cap+1。
Go复用错误分类，body期限也报告Timeout并关闭；Java每次读取使用总deadline
剩余时间，连续小分块不能延长请求。无重试/自动翻页，不认证MAC。
token长度先于解析，Java还在编码分配前以字符长度预拒绝大String。
解析受131072 bytes、16容器深度、16384节点及u64词法/范围限制。

严格校验重复/未知/缺失字段、数字类型、状态、ID匹配、行顺序/数量/筛选、
工作预算、游标版本/byte arrays/revision/epoch/after推进。空过滤页可以有
token；terminal页仍校验旧revision。没有目录全收集、文件hash或新依赖。
共享fixture现登记全部七个逻辑消费者；不等同全部语言的完整管理面。
完整SDK脚本新增Java RetentionContractTest；Go原全部tests自动包含新用例。

## 冻结候选、原失败与真实终态

以下目录均在本分支target/verification，保留source/runner SHA、原命令、
标准输出/错误、程序SHA及8 GiB容量保护记录；运行期间未改动源码/docs。

1. adr-0432.sdk-read.fPgkHtIJ：9b46ee9d，handle7118，05:33:19 UTC终态1。
   环境/Go格式/Go test程序编译通过；执行错误cwd使金标缺失，随后原HTTP
   测试监听又被沙箱拒绝。没有把panic或未执行用例记为通过。
2. adr-0432.sdk-read-cwd.gbWiNNDs：相同源码/编译程序，只修cwd，handle7813
   于05:34:53 UTC终态1；原金标通过，但同一本机监听权限拒绝仍发生。
3. adr-0432.sdk-read-loopback.EbVP3ziz：经批准本机回环，复用原Go程序，
   handle45666于06:20:24 UTC真实终态0。Go所有测试、vet及race通过，
   Java --release 8/-Xlint:all/-Werror、全部class major52、原ClientContractTest
   和82个新具名检查通过。Cargo JSON绑定新root test程序和fresh daemon；
   实际Go/Java到daemon、TERM/wait/同目录重启E2E1通过，四个客户端阶段PASS。
   root lib/tests/all-feature strict、fmt/架构/正式文档/原GCC ARM64 cross通过。
4. c277b38a只变更Go测试、Java RetentionCodec与Java测试三个文件；
   adr-0432.sdk-read-bounds.gM9xUNwi在执行前逐项检查git diff及其余所有
   旧source SHA/原程序SHA。handle2427于06:32:32 UTC真实终态0：
   只编译/执行Go受影响page rejection 25叶用例，Java89具名检查及实际
   Go/Java E2E补验通过。复用9b46ee9d root/daemon/Go live程序，Java使用新
   classes；未重复Rust编译、strict/cross、完整Go/race或其他语言回归。

有效列项按不同测试名称取并集并排除父容器重复计数：Go72叶用例
（63新增、9原相关）、Java89具名新增、实际进程1，共162不同用例获得
有效成功；另原Java ClientContractTest main执行通过，不臆造其内部用例数。
Go旧live1跳过不计覆盖，race和补验重复不叠加。9b46ee9d原Go全suite/race
与c277b38a新增局部证据分开，不声称最终候选所有测试从头重新执行。

## 实际服务与制品身份

三Building目录来自真实WAL夹具；Go/Java独立进程各自读取首行1、次页2/3、
get3、health total/building3、空Retired筛选仍有token及tenant-owner403。
daemon正常退出后在同目录重启，两种原token均409 RETENTION_CATALOG_CURSOR，
retryable=false，catalog revision仍3。不使用mock/云服务器/扩大deadline。

实际root test SHA：
7f1438f050b8ef933569e82802c486a47d9a9dfcaaf101e5285f5c72633f5c70。
实际daemon SHA：
e1c063e3436b7ca5f9557e521544bea60b380f482ddc52b1c08e2d5e13ad202a。
Go live SHA：
df173df1d0fc4ad85bbbc4dca429f9b3a52de9dc977e23ad4cfc7fa3eadaff7d。
root程序gzip -1 -n归档为loopback目录actual-e2e-9b46ee9d.gz并解压SHA核对；
daemon同SHA历史归档复用。两候选全部Java class SHA和实际Go test/race/live
程序保留，不以源码解释执行或旧daemon路径冒充新构建。

root test初次构建Cargo显示1m 04s（guard阶段65.046秒）；真实E2E行为1.92秒；
root strict Cargo35.11秒、原cross30.22秒。补验E2E与重复次数不作为性能样本。
实际命令/时间以原stdout/stderr为准；构建耗时不算检索延迟。

## 未覆盖及剩余门禁

环境Rust1.98.1、Go1.24.2、OpenJDK17.0.16、GCC14.2.0/原musl builder；
jobs2/incremental0，持久ext4 TMPDIR、8 GiB容量保护。class major52不是
Java8实际runtime认证；本机Go不是最低Go1.22或原生ARM64验证。
原ARM cross不是双原生，虚拟/共享持久卷不证明物理HDD性能。

没有本轮全workspace L3、production/全SDK矩阵、物理HDD/性能/fuzz/安全长稳。
完整Retention写生命周期、历史常驻预算、Ready恢复/取消计量、原1ms/Retired
间歇根因及最新完整组合仍开放；当前分支未合主线。
产品、预算、默认并发、期限及命名门禁样本数未放宽。
