# ADR-0496：可移植native GCC宿主ABI绑定

- 日期：2026-10-12；状态：runner已实现且远程native构建链通过，完整L3在后续测试失败
- 承接：ADR-0495候选远程严格Clippy失败
- 范围：远程验证环境；不改变产品源码、格式、API、编译feature或优化级别

## 问题与诊断

ADR-0495新候选在第三个全新远程根完成setup、161秒稳定准入以及preflight、
loopback、fmt、architecture、formal-docs、gate-tools后，严格Clippy从零编译24秒
退出101。固定GCC 14.2已经运行，但该编译器由非multiarch布局主机构建，默认
搜索`/usr/include/bits`和传统lib目录；目标Debian glibc把headers与CRT放在
`x86_64-linux-gnu`子目录，`zstd-sys`首先因缺少`bits/libc-header-start.h`失败。

失败全程I/O full avg10不超过1.50%、CPU some不超过1.30%、memory full为0，
不是压力问题。独立探针只增加multiarch include时通过编译但链接缺`crt1.o`；同时
增加multiarch library路径后，以同一GCC 14.2成功编译、链接并运行动态x86-64
ELF。不得改用系统GCC 12.2、root安装、系统软链接或跳过native C依赖。

## 固定宿主ABI描述

本次远程x86-64 L3绑定以下宿主ABI输入：

- glibc版本必须精确为2.36，机器必须为x86-64；
- include根为`/usr/include/x86_64-linux-gnu`，必须具有
  `bits/libc-header-start.h`；
- library根为`/usr/lib/x86_64-linux-gnu`和`/lib/x86_64-linux-gnu`，必须具有
  `crt1.o`、`crti.o`、`crtn.o`、`libc.so`及动态loader；
- 所有路径必须为绝对路径，关键header/CRT/libc/loader身份写入SHA-256证据；
- native阶段只通过`CPATH`和`LIBRARY_PATH`补齐宿主ABI搜索，`CC/CXX`仍严格指向
  已打包GCC/G++ 14.2.0，不设置降级compiler或联网获取sysroot。

preflight必须先用固定GCC 14.2从stdin编译最小C程序，输出放在本次持久runtime，
验证ELF x86-64、动态loader、实际运行退出0以及`gcc -print-file-name=crt1.o`
落入绑定library根；任一条件失败即在Cargo重型阶段前关闭。

## 架构隔离

`CPATH/LIBRARY_PATH`只属于native x86-64。ARM64交叉阶段启动时必须显式清除两者，
继续由`COGNIVIUM_RUST_BUILDER_ROOT`内`aarch64-linux-musl` GCC 14.2.0、headers
和sysroot独立完成全workspace/all-target/all-feature检查。不得让x86-64 glibc
header、CRT或library进入ARM64命令环境。

## 执行与裁决

现有失败根保存且不续跑。runner实现完成后，先做shell静态检查和最小ABI探针，
再绑定同一源码revision/tree制作新runner manifest；第四个全新远程根从artifact
SHA、setup、稳定准入和完整顺序链开始。语言工具链、依赖及源码bundle字节未变时
允许按原SHA只读复用。

只有新根同一runner全链退出0才可记录`software_l3_pass=true`。宿主ABI绑定只解决
远程native构建输入，不把该虚拟逻辑卷记为物理HDD，也不替代原生ARM64执行、
双向互换、性能/RSS/P99、安全、断电或长稳门禁；`execution_ready=false`。

## 实现与诊断终态

runner已加入固定ABI描述、关键文件SHA、preflight最小ELF及native环境绑定；ARM64
阶段用`env -u CPATH -u LIBRARY_PATH`隔离宿主输入。shell语法及静态检查通过。
失败根中的完整preflight探针以GCC 14.2编译、链接、加载并运行成功；七个关键
header/CRT/libc/loader均取得SHA。进一步在独立target执行locked/offline
`cognivium-page-codec`构建，原失败的`zstd-sys`及上层`zstd-safe`、`zstd`全部
成功，18.06秒退出0。

上述仅是失败点诊断，不续跑第三个失败根，不计L3通过。详细结果见
[验证记录](../PORTABLE_NATIVE_HOST_ABI_VERIFICATION.md)和
[结构化摘要](../evidence/portable-native-host-abi-0496.json)。

第四个全新根随后用该runner完成preflight、gate-tools、219秒严格Clippy及607秒
workspace全量构建，证明native宿主ABI绑定已贯通真实组合；workspace测试在另一个
文件系统身份测试合同上以176通过/1失败退出，见ADR-0497。完整L3仍未通过，不能把
ABI阶段成功拼接为终态。
