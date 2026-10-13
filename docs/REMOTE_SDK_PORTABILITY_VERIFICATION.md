# 远程SDK可移植性门禁验证

- 日期：2026-10-13
- 范围：ADR-0499、ADR-0500、ADR-0501
- 状态：本地/远程定向及第八根完整SDK阶段通过；第八根稍后失败，第九根待执行
- 执行就绪：`false`

## 完整L3事实边界

第六个全新根从冻结包执行，已通过workspace测试和ARM64交叉，在production构建期间
前台SSH断开；runner的HUP trap按设计终止进程。没有Cargo错误，该轮只记基础设施中断。

第七个全新根改用`PPID=1`的独立session，取得193秒稳定准入，并依次通过preflight、
loopback、fmt、architecture、formal-docs、gate-tools、严格Clippy（215秒）、workspace
build（610秒）、第二次稳定准入（111秒）、workspace tests（753秒）、ARM64交叉
（224秒）、production build（8,022秒）、production制品检查及第三次稳定准入（112秒）。
`client-sdk`在119秒退出123，fail-fast后续阶段未执行。

第七根失败只来自JDK在`LC_ALL=C`下把未显式编码的UTF-8源码按ASCII读取，产生94个
`unmappable character`。该轮不是L3通过，不能与本报告的定向成绩拼接；其stages日志
SHA-256为`317c1317b916837dfd241fd712cc09e26087fe111911d19ff8b22afec9f07364`。

第八个全新根从setup重新执行，完整通过workspace、ARM64交叉和production阶段；
`client-sdk`在199秒退出0，后续C ABI、MCP合同、五SDK daemon E2E、Retention控制及
publication fault矩阵也通过。该根随后在无关的legacy snapshot commit身份误拒绝中
退出1，见[ADR-0502验证](PINNED_SOURCE_TREE_IDENTITY_VERIFICATION.md)。因此三项SDK
修复已在完整runner阶段实际通过，但第八根仍不是完整L3通过。

## 三项修复

| ADR | 设计/实现 | 生产合同 |
| --- | --- | --- |
| 0499 | `17056b82` / `18dceb04` | 唯一Java编译helper固定UTF-8、Java 8、全警告即错误；目标必须为空且helper不递归删除调用者路径 |
| 0500 | `400a6629` / `a47e660c` | wheel只接受legacy或规范化许可证位置之一，并逐字节绑定源许可证；保留路径、大小、数量、symlink和可复现门禁 |
| 0501 | `f2383830` / `0a3276ed` | wheel以离线`pip --target`装入空目录，`python -I`导入并证明模块来源；不隐式依赖发行版`python3-venv` |

三项均先提交设计再实现。未改变SDK API、wire、运行时依赖、服务端、重试、deadline或
发布版本。

## 本地验证

- `LC_ALL=C` Java编码合同通过，全部class为major version 52；
- gate-tools通过；完整client SDK在获准loopback边界通过；沙箱内六项Rust HTTP测试因
  `TcpListener::bind`被拒的环境失败保留，不移记为产品失败；
- Python许可证5项合同通过；完整Python SDK为328通过/0失败/1显式live跳过，双份
  wheel/sdist逐字节相等，离线隔离安装通过；
- architecture和formal-docs通过；本批次没有重复workspace、ARM64或production重链。

## 远程持久盘定向验证

验证根、`TMPDIR`、Cargo target和所有打包工作区均位于持久ext4；固定`LC_ALL=C`。
工具环境为OpenJDK 17.0.16 LTS、Python 3.11.2、pip 25.1、setuptools 82.0.1、
Go 1.24.2及Node 22.14.0。

| 门禁 | 结果 | 证据SHA-256 |
| --- | --- | --- |
| Java C-locale编码/Java 8 class | 通过 | `46612c53c8c70321cac4b054a80570f5f5a27930de790e869f67bdaa8cb0f04c` |
| 完整gate-tools stdout | 通过 | `7e8d0c3b71857751f1b1f8908a9f48cc8d78394f6e91a1a91853ae1f60a8e795` |
| 完整gate-tools stderr | unittest成功摘要 | `a53664b759576bbf6f0b94d0da246e1f509710180ecc3818671527eeab68a23e` |
| Python wheel 5项合同 stdout | 通过 | `4d2df7a96ce4a667da3ccf295f2d16c728a65ed0e861a3baa919f7bb469b02b5` |
| Python wheel 5项合同 stderr | 空 | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| 完整client SDK stdout | 退出0，71秒 | `5e2e2520260a3afd6b25eacd01b00c238168c9281c4f1ba53bd7095874c87837` |
| 完整client SDK stderr | 非失败构建器/npm通知 | `7e9450cc9125ee3e66f3fa3cf4d5a7d2f4b6070a4cf97170181f93aaed5b0f0e` |

完整client SDK终态明确报告Rust、Go、Java 8、Python、TypeScript合同/边界/打包全部通过；
TypeScript为80通过/0失败/1显式跳过，Python为328通过/0失败/1显式跳过，Java包含
socket及TLS真实合同。setuptools许可证弃用提示和npm包清单写入stderr，但退出码为0，
没有被过滤或伪装为空日志。

## 未关闭边界

定向L2和第八根实际阶段证明三项缺陷已在发现它们的远程环境关闭，但第八根稍后失败，
仍不构成完整软件L3。必须从ADR-0502实现及本记录制作确定性snapshot，在第九个全新根
从setup、哈希校验和稳定准入起完整执行；不得续跑第八根或复用其通过前缀。通过前
`software_l3_pass=false`、
`execution_ready=false`。远程虚拟盘不替代独占物理HDD，交叉编译不替代原生ARM64；
双向互换、性能/P99/RSS、安全、断电及24h/7d/30d长稳门禁继续开放。
