# ADR-0499：Java SDK源码编码门禁合同

- 日期：2026-10-13；状态：已实现，定向及第八根完整SDK阶段通过，第九个远程L3待执行
- 承接：ADR-0498、第六个远程基础设施中断及第七个远程软件L3失败
- 范围：Java SDK严格编译入口与门禁自测；不改变SDK API、HTTP wire、服务端、重试、deadline或classfile目标

## 问题与实证

第六个全新远程根完成workspace测试与ARM64交叉后，在production构建期间因前台SSH
会话HUP被runner主动终止；没有Cargo错误，该根只记基础设施中断。第七个根改用
`PPID=1`的独立session，从相同冻结包重新执行完整顺序链，取得：

- 193秒稳定准入，preflight/loopback/fmt/architecture/formal-docs/gate-tools通过；
- 严格Clippy 215秒、workspace build 610秒、workspace tests 753秒及ARM64 cross
  224秒均退出0；
- production build 8,022秒及production artifact解析/哈希退出0；
- client/retention稳定准入112秒后，`client-sdk`在119秒退出123并fail-fast。

失败前Rust和Go SDK合同已通过。Java编译报告94个`unmappable character`，全部来自
刻意覆盖中文、全角数字/字母、阿拉伯数字和非ASCII错误消息的负例源码。runner为
确定性证据固定`LC_ALL=C`；目标JDK 17.0.16在该环境的`file.encoding`、
`native.encoding`和`sun.jnu.encoding`均为`ANSI_X3.4-1968`。两个Java编译入口只固定
`--release 8 -Xlint:all -Werror`，未固定源码编码，`xargs`把javac失败映射为123。

同一冻结源码、JDK和持久ext4根仅增加`-encoding UTF-8`后严格编译137个class、零警告；
空诊断日志SHA-256为
`e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`。
因此这是门禁对宿主locale的隐式依赖，不是Java SDK语义或Unicode负例错误，也不是
运行期压力导致的编译器不确定性。

## 决策

1. 新增唯一共通入口`scripts/compile-java-sdk.sh`，固定发现并排序Java main/test源码，
   使用`javac --release 8 -encoding UTF-8 -Xlint:all -Werror`编译到调用者给定的空目录。
2. 共通入口不删除任意调用者路径；目标若已存在且非目录或非空则失败关闭。调用者仍
   负责创建受自身证据根约束的空目录，避免把可复用helper变成危险的递归删除接口。
3. `check-client-sdk.sh`和`test-retention-control-clients.sh`必须调用同一入口，禁止各自
   复制javac参数；后者的`java-build`继续由stage/capacity guard记录命令与资源边界。
4. 新增实际`LC_ALL=C`合同测试：确认输入确含非ASCII，调用共通入口成功，并以`javap`
   验证Java 8 major version 52。测试临时根必须位于仓库`target/gate-tools`持久文件系统，
   不能使用`/tmp`或tmpfs。
5. 保持runner的`LC_ALL=C`，不设置全局`JAVA_TOOL_OPTIONS`或修改系统locale；源码编码是
   编译单元自身的可复现合同。保留Unicode负例，不改成转义文本以掩盖源码编码缺失。

## 实现与验收计划

1. 先提交本ADR，再实现共通编译入口、两个消费者接线和gate-tools回归；
2. 本地使用Rust 1.98.1、GCC 14.2.0和既有JDK，执行新增C-locale合同、gate-tools、
   `check-client-sdk.sh`及正式文档/架构检查；完整workspace不因该脚本补丁重复执行；
3. 将实现tree传入远程持久ext4，先以`LC_ALL=C`运行共通入口和完整client SDK；
4. 只有定向通过后才制作第八个全新L3根。第七个失败根不续跑，不把其production前缀
   与新候选拼接；第八轮继续使用脱离SSH生命周期的独立session。

完整L3通过前`software_l3_pass=false`、`execution_ready=false`。本决策不关闭原生
ARM64、物理HDD、双向互换、性能/P99/RSS、安全、断电或24h/7d/30d长稳门禁。

## 实现终态

`18dceb04`交付唯一Java编译helper、两个消费者接线和真实C-locale gate-tools回归。
远程OpenJDK 17.0.16、`LC_ALL=C`、持久ext4中，编码合同、完整gate-tools及后续完整
client SDK均通过；原94个不可映射字符不再出现，137个class保持Java 8 major 52。
完整结果见[验证报告](../REMOTE_SDK_PORTABILITY_VERIFICATION.md)及
[结构化摘要](../evidence/remote-sdk-portability-0499-0501.json)。第七个L3失败事实保留，
第八根client SDK在199秒退出0并越过本缺陷，随后在无关的legacy源码身份门禁失败；
第九个全新根通过前仍不声明软件L3通过。
