# ADR-0500：Python wheel许可证布局兼容合同

- 日期：2026-10-13；状态：已实现，定向及第八根完整SDK阶段通过，第九个远程L3待执行
- 承接：ADR-0499、远程Java源码编码定向复验
- 范围：Python SDK wheel内容验证与打包门禁；不改变SDK API、wire、运行时依赖或发布版本

## 问题与实证

ADR-0499实现后，远程持久ext4、`LC_ALL=C`环境中的Java编码专项测试和完整
`gate-tools`均退出0。完整`check-client-sdk.sh`也越过原Java失败点，完成Rust、Go、
Java/TLS、Python lint/typing及323项Python测试，随后在Python wheel内容验证处退出1。

失败环境为Python 3.11.2、setuptools 82.0.1。它生成的许可证成员为
`cogniviumdb-0.1.0.dist-info/licenses/LICENSE`；现有验证器只接受旧布局
`cogniviumdb-0.1.0.dist-info/LICENSE`。诊断wheel SHA-256为
`7701ef92a35abc9ecbad60bb9282eec06e65602cd073b5b74899b4bac663c4f4`。
METADATA、RECORD和许可证内容均已生成，故失败来自验证器把一个构建工具历史布局写死，
不是产物缺许可证，也不是SDK测试或业务语义失败。

## 决策

1. wheel验证器接受且只接受两个已知的许可证成员位置：legacy的
   `dist-info/LICENSE`与当前规范化的`dist-info/licenses/LICENSE`。必须恰好存在一个，
   两者同时存在、都不存在或出现其他许可证别名均失败关闭。
2. 不能仅凭路径判定合规。验证器必须读取wheel中的许可证字节，并与仓库
   `sdk/python/LICENSE`逐字节相等；空文件、被替换文本和重复许可证均不得通过。
3. 保持既有成员数量、解压总量、路径穿越、目录前缀和symlink边界；不为兼容布局放宽
   wheel的通用成员白名单，也不依赖setuptools版本字符串分支。
4. 增加纯Python回归，分别覆盖legacy、规范化、缺失、重复和内容篡改五类合同。
   测试归入现有Python SDK门禁，并使用调用者提供的持久`TMPDIR`。
5. 暂不把`project.license`改为只被较新setuptools接受的PEP 639字符串，也不提高
   `setuptools>=68`下限。本改动保持当前支持区间可构建；工具产生的去除计划与许可证
   元数据升级另行设计，不能与L3阻断修复混合。

## 实现与验收计划

1. 先提交本ADR，再修改验证器并加入回归；
2. 本地运行验证器回归、完整Python SDK门禁、架构和正式文档检查；不因小范围Python
   验证器补丁重跑已经通过的workspace/ARM64/production前缀；
3. 在相同远程持久根、setuptools 82.0.1和`LC_ALL=C`下重跑完整client SDK门禁，确认
   Java修复和两种wheel布局兼容合同共同生效；
4. 定向通过后，把ADR-0499与本ADR实现一起装入第八个全新根，从零运行完整软件L3；
   不续跑或拼接第七个根的通过前缀。

完整L3通过前`software_l3_pass=false`、`execution_ready=false`。本决策不关闭原生
ARM64、物理HDD、双向互换、性能/P99/RSS、安全、断电或24h/7d/30d长稳门禁。

## 实现终态

`a47e660c`实现双布局精确选择、源许可证逐字节绑定和5项正反合同；验证support随sdist
交付，避免源码包携带无法导入的测试。setuptools 82.0.1规范化布局及本地legacy布局
均通过，远程双构建逐字节可复现。完整结果见
[验证报告](../REMOTE_SDK_PORTABILITY_VERIFICATION.md)及
[结构化摘要](../evidence/remote-sdk-portability-0499-0501.json)。

第八根完整client SDK阶段在199秒退出0，随后在无关的legacy源码身份门禁失败；第九根
通过前不声明完整软件L3通过。
