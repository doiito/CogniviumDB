# 原生推理隐私准入验证

日期：2026-10-06。状态：Partial；本地实现，发布阻断未关闭。
先行设计 `0e690ce3`、supervisor细化 `dd110d04`，均早于实现。

## 实现边界

独立privacy模块要求启动进程前设置规范值 `ORT_DISABLE_TELEMETRY=1`。
Linux原生加载入口在文件打开、hash、动态加载和已初始化快路径之前检查；不满足返回
`SPARSE_NATIVE_PRIVACY`，不回显环境内容、不修改多线程宿主进程环境。环境builder另外显式关闭遥测。
服务和真实模型脚本默认设置该值；启用稀疏模型的supervisor在打开控制store前检查，
仅把所需变量加入worker允许继承集合，不扩大共通Process executor的隐式环境。

## 已取得证据

日志位于主线 `target/verification/adr-0374/`，测试TMPDIR也位于此持久目录。
固定Rust 1.98.1、native GCC `/usr/local/gcc-14.2.0`，不使用临时内存盘或远程模型。

- `before-privacy.log`：旧实现进程负例失败，实际返回 `SPARSE_RUNTIME_IO`，期望隐私准入错误。
  负例只传不存在的库路径，未为重现问题加载可发遥测的原生库。
- `adapter.log`：完整adapter/all-features 16项单元通过，另1项集成测试通过。
  两项新单元覆盖缺失/空/非规范/非UTF-8及错误脱敏；集成测试启动四个新进程，分别缺失、0、true、1，
  前三种在原生I/O之前拒绝，规范1继续到预期不存在文件错误；资源预算不变。
  四种子场景是1个集成测试，不重复计数。库文档测试0项。

## 尚未取得的证据

实现未提交；supervisor最小继承测试、固定真实模型在取消CI/内部测试豁免后的独立文件/网络系统调用轨迹、
Engine/HTTP/33窗口重验、严格Clippy、ARM64交叉及合并后完整workspace/production/SDK/ABI/E2E待完成。
即使上述通过，也只约束受测固定原生二进制；原生ARM64、独立安全审计、真实物理介质和长稳另行验收。
旧工作树中的`:memory:.ses`保留，没有证明历史实际外传，不以删除或忽略文件代替修复。
