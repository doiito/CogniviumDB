# 授权快照热更新与私有凭证来源验证

- 日期：2026-10-14
- 设计：`bc1949cf64de07fb267d7493a27ed25f6b7dbe63` / tree
  `cf16e91096e70b54d9fd87d969809964a91bf77f`
- 实现：`eaa76972faf11835f0aa51c829addab828954aba` / tree
  `07f9851df51fdecc84e858f7f2dca1ed651a5b3b`
- 状态：L2、规定ARM64交叉和远程production daemon E2E通过；当前候选尚未执行完整软件L3，
  全产品仍为`execution_ready=false`

## 已验证合同

[ADR-0506](adr/0506-reloadable-authorization-snapshot-source.md)已按模块边界实现：请求层只依赖
`ReloadableAuthorizer`不可变快照，daemon控制面独立负责安全文件读取和低频轮询，共通私有文件
读取位于shared模块。所有请求共享同一authorizer；managed-replica只切换数据库lease，不拥有第二份
授权状态。

专项验证覆盖严格递增非零generation、同内容恢复、错误候选失败关闭、旧快照在途租约、跨代低基数
指标、provider不可用的503/no-store与readiness、静态字符串兼容路径以及副本Router复用。私有文件合同
覆盖绝对UTF-8路径、非符号链接普通文件、精确`0400/0600`、8 MiB上限、UTF-8/控制字符、no-follow
打开、路径/fd身份与读取前后身份复核。请求热路径不执行文件I/O、解析或轮询。

## 实际软件门禁

| 门禁 | 结果 |
| --- | --- |
| `ReloadableAuthorizer`并发/单调/失败关闭 | 2通过/0失败 |
| API授权热更新合同 | 2通过/0失败 |
| daemon授权定向合同 | 6通过/0失败 |
| managed-replica bearer回归 | 1通过/0失败 |
| daemon完整二进制测试 | 33通过/0失败 |
| 主库完整`--lib --all-features` | 859通过/0失败/42忽略 |
| strict Clippy、architecture、formal-docs | 全部退出0 |
| 全工作区ARM64交叉 | 规定GCC 14.2.0工具链，退出0，用时2分58秒 |

主库完整测试在本机持久工作树中执行。一次远程尝试因把`CARGO_TARGET_DIR`放在源码树外，而三个既有
HDD夹具要求源码树`target`父目录存在，得到3个`ENOENT`；该次不计通过，也不拼接其856个成功前缀。
本机规范运行随后完整执行901项并取得上述859/0/42终态。该夹具环境前置问题没有被记为产品通过，
也没有通过放宽断言处理。

## Production daemon E2E

远程原生x86-64 production构建使用Rust 1.98.1与GCC 14.2.0，在持久ext4文件系统
`/dev/sda2`上完成：

| 项目 | 结果 |
| --- | --- |
| production构建 | 退出0，用时10分20秒 |
| `cogniviumd`字节数 | 26,316,024 |
| `cogniviumd` SHA-256 | `dd39f49a8f24b414e3fbd1c724be0000073d108fea56205559f9967b1e3e8c72` |
| 构建日志 SHA-256 | `8f91c6900a0ff33f8790e80df48f06f604bbc054d2e0f5425f0ebe94fc7eb478` |
| E2E日志 SHA-256 | `3e2875e679488fd7f5f418291ea1f4b9c01be49089d4730267c642d40d611749` |

E2E以显式制品路径和上述摘要消费同一production二进制；工作目录位于源码树
`target/e2e-tmp`，未使用`/tmp`或tmpfs。实际链完成`0600`初始文件、旧key成功、原子发布
N+1、新key成功与旧key拒绝、坏文件下ready/业务失败关闭、N+2恢复、重启后只接受N+2，最后对
日志和输出执行秘密扫描。终态为：

```text
AUTHORIZATION RELOAD E2E PASS: monotonic rotation, fail-closed recovery, restart and redaction
```

首次远程调用在定位错误的源码子目录前停止，第二次在前置检查发现缺少`rg`后停止，两次均未启动
daemon。最终调用使用实际源码目录，并只加入5.2 MiB静态扫描工具后完整退出0；没有重建、替换或
修改production制品。

## 裁决与开放边界

ADR-0506定义的静态API key安全文件装载、单调热更新、撤销传播、故障关闭和真实daemon专项已达到
L2验收要求。它没有实现mTLS/OIDC、签名短期token、对象或关系级ABAC、静态数据加密/KMS、外部
不可变审计、break-glass或渗透测试，也不把API credential轮换称为数据密钥轮换。

当前实现晚于第十二个完整软件L3基线；本记录不能把历史L3成绩移记给
`eaa76972faf11835f0aa51c829addab828954aba`。后续应在下一个稳定批次执行一次完整L3，并把本场景接入
长期soak编排。原生ARM64运行、双向互换、物理HDD性能、安全组合、断电和24h/7d/30d长稳仍开放，
因此`software_l3_pass=false`（对当前候选），`execution_ready=false`。
