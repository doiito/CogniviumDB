# 有界 Bearer 与五语言审批 SDK 验证记录

- 日期：2026-10-14
- 设计：ADR-0508 A/B
- 实现提交：`c7065d76`、`4a470d59`
- 结论：A/B 软件门禁通过；MCP 私有审批来源、真实签名双审批 production E2E、完整 L2/L3
  和双原生运行仍未完成。

## 已验证实现

`sdk/contract/v1-credentials.json`是五语言唯一边界 oracle：主凭据和审批凭据均为
8～16,384 字节，只接受 ASCII 字母、数字和`-._~+/`，拒绝 padding、空白、控制字符、
Unicode、冒号、百分号及超限输入。静态 API key 登记仍保持 512 字节上限。

Rust HTTP、签名 token、私有 token 文件和 Rust SDK 共用独立 safe、std-only
`cognivium-credentials` crate。Python、TypeScript、Go、Java 各自只有一个包内词法实现，
主凭据和审批凭据复用该实现；共享 oracle 防止语言间规则漂移。

Python新增同步/异步`establish_deletion_hold`和`release_deletion_hold`。TypeScript新增
`requiresApproval`端点属性、两个治理 helper 和非枚举私有 symbol 审批选项；序列化普通
选项不能看到凭据。Go/Java既有治理 helper与统一边界对齐。所有语言都证明普通端点拒绝
审批凭据、非法值在 transport 前失败、请求/配置和调试呈现不回显秘密。

Java HTTP/1.1编解码器把受信任出站请求头预算与不受信任入站响应头预算分离：出站为有界
64 KiB，足以同时携带两个精确16 KiB凭据和协议头；入站仍保持32 KiB，未扩大原响应攻击面。

## 验证结果

最终候选执行`./scripts/check-client-sdk.sh`退出0：

- Rust客户端全部目标测试和strict Clippy通过，其中transport SPI覆盖精确16 KiB双header、
  非法审批凭据零调用和Debug脱敏；
- Go `test`、`vet`、race测试通过；共享oracle和精确最大双header通过；
- Java 8 `-Xlint:all -Werror`编译、class major 52、全部合同、socket/deadline和TLS门禁通过；
- Python Ruff、格式、Mypy和测试为331通过、1个需要外部live服务的用例按条件跳过；两次
  wheel/sdist摘要一致，隔离离线安装烟测通过；
- TypeScript ESLint、严格TypeScript、全部13个测试文件、离线audit、两次npm制品摘要
  一致及离线安装烟测通过；
- 最终汇总为`CLIENT SDK PASS`。

A阶段另已通过受影响Rust三crate共91项、root HTTP边界2项、静态key9项、replica私有
token 1项、strict Clippy、架构门禁，以及固定GCC 14.2.0工具链的ARM64
workspace/all-target/all-feature交叉检查。

所有本阶段新增/修改的SDK源文件均低于3,000行。测试恢复的`node_modules`和构建输出均在
既有忽略目录内，不进入提交。

## 未关闭范围

本记录不证明MCP审批broker、数据库真实签名主/审批token组合、信任轮换期间的治理调用、
production daemon跨重启E2E、原生ARM64运行、性能/fuzz长期活动或完整L2/L3。既有五个
Retention组合期限失败仍保留，不能被本次SDK门禁覆盖；全产品`execution_ready`继续为false。
