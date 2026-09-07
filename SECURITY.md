# Security Policy

请不要在公开 issue 中披露安全漏洞。请通过 GitHub Security Advisories 的私密报告入口提交复现步骤、影响版本和建议修复；维护者应在 3 个工作日内确认，并在完成修复与受影响版本评估后协调披露。

当前支持最新 minor 版本。安全响应覆盖跨租户访问、WAL/备份完整性、鉴权绕过、资源耗尽和供应链问题。生产部署必须在 TLS/mTLS 入口之后运行、限制数据目录权限，并通过 secret manager 注入 API key。
