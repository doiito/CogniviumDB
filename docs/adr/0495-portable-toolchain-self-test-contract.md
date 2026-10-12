# ADR-0495：可移植工具链根的自测合同

- 日期：2026-10-12；状态：已实现/L2及远程gate阶段通过，完整L3仍未通过
- 承接：ADR-0494远程软件L3的`gate-tools`失败
- 范围：测试基础设施；不改变数据库格式、API、执行路径或性能参数

## 问题与证据

ADR-0494第二个全新远程根完成离线工具链解包、源码/legacy tree校验、Python
环境安装和152秒稳定准入；preflight、双向loopback、格式、架构与正式文档门禁
均退出0。`gate-tools`的前64个子测试通过后，`test_native_gcc_root.sh`退出2：
它无条件清除`COGNIVIUM_NATIVE_GCC_ROOT`，再要求
`/usr/local/gcc-14.2.0/bin/gcc`存在。

该行为在本机能够验证默认兼容性，但把“默认值不变”和“每台执行主机必须把
编译器安装到默认系统路径”混为一体。后者违反ADR-0494的非特权、用户目录、
显式可迁移根设计。失败阶段I/O full最大avg10为4.03%、CPU some低于2%、
memory full低于0.54%，不属于压力越线；不得通过远端系统软链接、root安装或跳过
`gate-tools`规避。

## 自测合同

专项测试在启动时只读捕获调用者传入的`COGNIVIUM_NATIVE_GCC_ROOT`：

1. 调用者未提供根时，运行真实默认路径用例，并继续要求解析结果严格等于
   `/usr/local/gcc-14.2.0/bin/gcc`和`g++`；
2. 调用者提供绝对根时，真实根用例必须保留并验证该根，不得在子shell中清除；
3. 两种路径都必须经生产函数验证可执行文件、gcc/g++精确版本14.2.0、匹配的
   x86-64 target，并校验导出的`CC`/`CXX`；
4. 用源码静态断言固定生产函数中的默认表达式仍为
   `${COGNIVIUM_NATIVE_GCC_ROOT:-/usr/local/gcc-14.2.0}`，使可移植执行不能掩盖
   默认值漂移；
5. 路径含空格、相对路径、缺失g++、错误版本、错误及不一致target的既有失败
   关闭用例全部保留。

不得新增跳过变量、主机识别、远端特例或弱化版本/架构断言。测试fixture继续位于
项目持久`target`，不使用`/tmp`。

## 验证与重新冻结

实现后依次执行：

1. 未设置override的专项测试，证明本机默认兼容性；
2. 显式设置真实GCC根的专项测试，模拟非默认部署；
3. 完整`test-gate-tools.sh`、格式、架构和正式文档门禁；
4. 确认改动只涉及测试合同与正式文档，再冻结新的源码revision/tree。

远程不得续跑失败根。新的L3根只复用SHA-256不变的只读语言工具链和依赖层，
必须替换新源码bundle、artifact manifest和绑定新tree的runner；从setup、稳定准入
到完整顺序链全部重新执行。只有新根同一runner全链退出0，才可记录
`software_l3_pass=true`。

## 边界

本修复只使自测与已经设计的工具链SPI一致，不证明远程L3通过，也不改变
`execution_ready=false`。原生ARM64、物理HDD、规模/RSS/P99、故障/断电、安全
审计及24h/7d/30d长稳仍是独立N门禁。

## 实现终态

实现提交`e412948d58f42a4d082c12f83d6798396c3ce285`（tree
`3b3f5ad29484d0acee3fa68305b92c82b3fb43f5`）以14增/4删完成合同：专项测试
启动时冻结调用者根，真实用例按effective root验证；未设置时仍解析原默认路径，
显式根不再被自测清除。新增精确源码断言锁住生产函数的默认表达式。

未设置override及显式`/usr/local/gcc-14.2.0`两次专项均通过；完整gate-tools的
64个Python用例、shell/native合同以及fmt、architecture、formal-docs全部退出0。
未增加skip、主机判断或远端路径，既有全部负例保持。详细结果见
[验证记录](../PORTABLE_TOOLCHAIN_SELF_TEST_VERIFICATION.md)和
[结构化摘要](../evidence/portable-toolchain-self-test-0495.json)。
