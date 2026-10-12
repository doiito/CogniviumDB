# 可移植native GCC宿主ABI绑定验证

- 日期：2026-10-12
- 设计提交：`4b241d47ddd45b5b5416f3cd552f4bdf51db92da`
- 产品/测试实现：`e412948d58f42a4d082c12f83d6798396c3ce285`
- 状态：runner诊断通过；第四个全新远程完整软件L3待执行

## 保存的失败

ADR-0495新候选在第三个远程根完成setup、161秒稳定准入、preflight、loopback、
fmt、architecture、formal-docs和gate-tools后，严格Clippy从零编译24秒退出101。
固定GCC 14.2已编译多个Rust/C依赖，首个确定错误是Debian multiarch布局下缺少
`bits/libc-header-start.h`；只补include后链接继续因`crt1.o/crti.o`缺失失败。
阶段内I/O/CPU/memory PSI均未越线。该根已封存，不续跑。

## 绑定和失败关闭

runner固定glibc 2.36、x86-64 multiarch include及两个library根，验证header、
三个CRT、libc linker script、实际libc和loader存在并记录SHA。native命令继续用
打包的GCC/G++ 14.2，只通过`CPATH/LIBRARY_PATH`提供宿主ABI。preflight在Cargo
前编译并运行最小ELF，核验架构、loader和CRT解析。ARM64交叉阶段显式清除两个
变量，禁止x86-64宿主ABI污染交叉sysroot。

## 诊断结果

| 检查 | 结果 |
| --- | --- |
| glibc/机器 | `glibc 2.36`、x86-64 |
| GCC/CRT解析 | 固定GCC 14.2，`crt1.o`解析到绑定multiarch根 |
| 最小C程序 | 编译、动态链接、loader核验和实际运行均通过 |
| ABI身份 | header、3个CRT、libc script/ELF及loader共7项SHA已记录 |
| 原失败点 | locked/offline `cognivium-page-codec`及zstd链从零构建18.06秒通过 |
| runner静态门禁 | Bash语法及shell静态检查通过，438行，低于3,000行 |

本诊断不等于严格Clippy或完整L3通过。第四个全新根必须复核制品SHA、从setup和
稳定准入开始执行同一完整顺序链；完成前`software_l3_pass=false`、
`execution_ready=false`。
