# ADR-0253：统一生产构建Rust工具链版本

- 状态：本机实现与质量门禁通过；原生ARM64和物理HDD认证待完成
- 日期：2026-09-22
- 关联：ADR-0175、0205、0232、0252

## 1. 决策依据

用户要求所有组件统一到Rust 1.89或更高版本，并选择长期稳定版本。Rust官方
没有指定LTS工具链：发布通道为stable、beta、nightly，官方支持最新stable。
截至2026-09-22，官方最新stable补丁版为1.98.1。故选用精确版本
`1.98.1`，不使用会随时间漂移的`stable`别名。版本证据：
https://blog.rust-lang.org/releases/ 和
https://doc.rust-lang.org/book/appendix-07-nightly-rust.html ；安全支持范围见
https://rust-lang.org/policies/security/ 。用户选择长期支持版本的意图在Rust
没有官方LTS的前提下落实为：生产构建精确固定最新已验证stable补丁版，定期
评估新版及安全公告，升级时重跑全部质量、双原生架构和性能门禁；不能把旧
固定版本称为持续获得官方安全维护的LTS。

## 2. 修改范围与不变量

工作区每个package的`rust-version`、`rust-toolchain.toml`、CI的x86-64与
ARM64工具链及Docker构建镜像必须同为`1.98.1`。精确钉住rustfmt和Clippy
随同一工具链运行；不改变Rust edition、数据库线格式、API或性能参数。历史
性能报告和当时的验证记录保留其原始编译器证据，不能机械改写成新版本。
工具链版本门禁静态检查以上所有活配置，防止今后新增package回退到旧MSRV。

## 3. 验收

先在本机安装1.98.1工具链；用`rustc --version`、`cargo --version`、
`cargo metadata`及静态门禁证明版本统一，再用该版本执行fmt、全工作区
all-targets/all-features Clippy、文件锁/复制/Engine相关测试、production构建、
本机HTTP E2E、架构/正式文档门禁。CI必须保留两个原生架构的同版本质量门禁，
本机x86-64不能冒充原生ARM64通过。若本机无法取得工具链，不能声称升级已
验证；云服务器只用于本机无法执行的测试，不用来绕过本机可修复的构建问题。
正常测试数据和性能报告放在持久卷；专门验证拒绝`/tmp`路径的负向用例可
显式创建`/tmp`小夹具，但不得把它的I/O或时间当成HDD性能证据。

## 4. 本机验证和发布边界

`rustc`/Cargo均报告1.98.1，`cargo metadata`中的全部53个工作区package
均声明该版本；`check-rust-toolchain.sh`同时核对CI和Docker精确钉版本。
本机已通过fmt、all-targets/all-features严格Clippy及全工作区测试、
production全目标构建、架构/正式文档门禁、默认和自适应压缩HTTP E2E、
Rust/Go/Java SDK、C ABI的共享/静态链接和ASan/UBSan/LSan，以及跨语言
真实服务E2E。`rust:1.98.1-bookworm`清单包含amd64/arm64；本机amd64
生产镜像构建、非root用户和无网络启动烟测通过。

首次全工作区测试受持久卷空间耗尽阻断；清理可重建的Cargo测试缓存后
backup包通过。另一个负向用例曾隐含`TMPDIR=/tmp`，改为显式`/tmp`拒绝
夹具后全工作区复跑零失败。以上不证明Rust 1.98.1相对旧编译器的物理HDD
性能无回归，也不能充当原生ARM64运行结果；这两项仍须独立认证。
本提交的CI原生质量作业因账户付款或spending limit在runner分配前失败，
`steps=[]`；所提供云机为x86-64且块设备型号是`LOGICAL VOLUME`，不满足
补齐原生ARM64或物理HDD认证的条件。详见
[双原生架构验证记录](../NATIVE_ARCHITECTURE_GATE_VERIFICATION.md)。

## 5. 本机固定编译链与多工作树缓存隔离

本机 C/C++ 编译器继续固定为 `/usr/local/gcc-14.2.0/bin/gcc`、
`/usr/local/gcc-14.2.0/bin/g++`，AR/RANLIB 使用同目录 gcc-ar/gcc-ranlib；
ARM64 使用 `/base-devp/rust-builder-linux-musl-14.2.0/aarch64-linux-musl/bin/` 下的
既定工具，通过 `scripts/check-arm64-cross.sh` 校验。不得因缓存或依赖错误改用系统默认 GCC。

每个同时保留的工作树必须拥有独立 CARGO_TARGET_DIR，不能切换源码路径后直接共用同一构建根；
尤其不能用“Cargo 返回 fresh”代替源码/依赖归属证明。可共享只读 registry 下载缓存，但不交叉使用
workspace 编译输出。受测源码、完整工作树文件摘要、Cargo JSON package/manifest/executable 和
实际产物 SHA256 必须一起保留；切换工作树遇到源码已有而依赖符号缺失时，保留原错误，使用新的
独立 target 复核，不删除共享缓存，也不把失败编译当作测试反例。

2026-10-07 的 ADR-0388 首轮反例在共享 target 中编译失败，缺失当前源码已有的执行指标和设备观察
接口；当次没有执行到测试断言。原日志保留；全新 graph 专用 target 已编译成功并复现真实断言反例，
随后修正代码通过专项、完整soak、Clippy及ARM64交叉，见[双门禁验证](../PAIRED_WALL_ACCEPTANCE_VERIFICATION.md)。
tmpfs 仅用于编译与编译临时文件，数据/备份/报告继续使用持久卷，8 GiB 容量保护不得放宽。
