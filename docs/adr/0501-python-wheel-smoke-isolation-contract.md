# ADR-0501：Python wheel烟测隔离合同

- 日期：2026-10-13；状态：已实现，定向及第八根完整SDK阶段通过，第九个远程L3待执行
- 承接：ADR-0500、远程完整client SDK第二次定向复验
- 范围：Python SDK wheel离线安装烟测；不改变SDK、打包内容、运行时依赖或发布版本

## 问题与实证

ADR-0500实现传入远程持久ext4根后，5项许可证布局合同通过，完整client SDK门禁中的
Rust、Go、Java/TLS、Python lint/typing、328项Python测试、两次wheel/sdist构建、内容
验证及逐字节可复现比较全部通过。随后烟测在`python3 -m venv`退出1：服务器Python
3.11.2未安装发行版拆分的`ensurepip/python3-venv`附加组件。

该失败发生在wheel安装之前。`venv`不是CogniviumDB Python SDK的运行时依赖，现有门禁
也没有在preflight声明这一宿主能力。因此，要求每个验证宿主都附带发行版专属venv包，
既扩大环境依赖，也没有增加对wheel本身的验证强度。

## 决策

1. wheel烟测使用`python3 -m pip install --no-deps --no-index --target EMPTY_DIRECTORY`，
   将待测wheel安装到门禁持有的空目录，不创建venv、不访问网络、不解析依赖。
2. 导入验证使用`python3 -I`隔离模式，显式把安装目录置于`sys.path[0]`，检查协议版本；
   同时解析`cogniviumdb.__file__`，必须位于该安装目录之下，防止宿主已有同名包假通过。
3. 安装根继续位于仓库`target/client-sdk`或调用者提供的持久`TMPDIR`，由现有trap只删除
   本次`mktemp`返回的精确目录。不得改用`/tmp`固定路径。
4. 保留两次确定性构建、逐字节比较、产物结构/许可证内容验证；本决策只替换烟测隔离
   机制，不降低打包、安全或可复现性门禁。

## 实现与验收计划

1. 先提交本ADR，再修改`check-python-sdk.sh`；
2. 本地运行完整Python SDK门禁，确认328项测试、双构建、离线安装和隔离来源断言通过；
3. 在同一远程持久根、无`ensurepip`的Python 3.11.2环境重跑完整client SDK；
4. 定向通过后将ADR-0499至0501的实现共同装入第八个全新根，从零执行完整软件L3，
   不拼接第七个根的通过前缀。

完整L3通过前`software_l3_pass=false`、`execution_ready=false`。本决策不关闭原生
ARM64、物理HDD、双向互换、性能/P99/RSS、安全、断电或24h/7d/30d长稳门禁。

## 实现终态

`0a3276ed`以离线`pip --target`和`python -I`替代隐式`venv/ensurepip`依赖，并验证
实际导入文件位于本次空安装根。无`python3-venv`的远程Python 3.11.2环境中，完整
client SDK 71秒退出0。完整结果见[验证报告](../REMOTE_SDK_PORTABILITY_VERIFICATION.md)
及[结构化摘要](../evidence/remote-sdk-portability-0499-0501.json)。

第八根完整client SDK阶段在199秒退出0，随后在无关的legacy源码身份门禁失败；第九根
通过前不声明完整软件L3通过。
