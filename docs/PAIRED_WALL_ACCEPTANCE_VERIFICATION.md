# 配对构建 wall 双门禁验证

- 日期：2026-10-07
- 设计先行：ADR-0388；分支提交 `efd332c2`
- 实现：`61f861ae`，独立分支专项通过，未合入主线
- 结论：修复验收判定缺口；不代表实际模型性能达标

## 反例与实现

旧 c9f652ff 实现的正式采样包含 60.435/65.494 秒两个超标但功能成功的样本，原 summary
未检查 wall 上限。新增无 sleep 的确定性反例：成功收据把 elapsed 设置为 60,000,000,001 ns，
旧实现错误接受。新实现将功能与 wall 分离，综合 passed 同时要求两者通过。

固定 policy 为 version=2、60,000,000,000 ns；有效范围 0 < elapsed <= limit，
None/零/溢出/超限不通过。header、参与身份摘要的 provenance 和 summary 都携带 policy；
summary 分开计数功能失败和 wall 失败/缺证，总失败按臂计数，不重复累加。
计数仅在完整帧 sync 成功后更新。超标不伪造 API 错误，不跳过结果/关闭验证，继续另一臂，
保留失败 pair 与父 bundle；不会把已提交事务说成未发生。

Python 启动器逐帧校验原始 elapsed 和固定 policy，拒绝 bool/float/string/缺失/零/超限，
不接受“成功 summary 覆盖失败样本”。Rust/Python 共用版本化 golden，
Python golden 检查已接入常规 gate-tools，不只在手工专项执行。

## 构建缓存失败与真实负例分开保留

证据根：独立分支 `target/verification/adr-0388/wall.iQUvMm/`。

首轮 `negative.log` 使用之前被另一工作树更新的共享 target，编译因依赖旧接口失败，
未到测试断言，不能记作功能反例。未删除共享缓存或更换编译器。
改用全新 graph 专属 `/tmp/cognivium-graph-0388.ceSfRl/target`：
`negative-isolated.log` 证明编译成功，01:48:18 UTC 测试以
“accepted slow build: 60000000001 ns”失败，退出101；完整源码哈希和 Cargo JSON 保留。
开始时 HEAD=efd332c2，构建期间仅工具链文档提交为a9c40580，测试源码清单复核不变。

## 修正后验收

正向链从 01:51:30 到 01:59:00 UTC，退出0；测试时a9c40580加待提交实现，
含新增文件的源码哈希、patch、dirty、成功 Cargo JSON 与实际产物摘要均保存。
随后只为 gate-tools 增加调用新 Python golden 的一行，独立完整工具门禁于01:59:41 UTC退出0；
该脚本独立摘要与其余原源码清单分别复核后提交为61f861ae。

| 检查 | 结果 | 边界 |
|---|---|---|
| 配对专项 | 27通过、1显式忽略 | 包含原失败反例、14项跨语言数值边界、双维度计数、原错误保留、两臂执行和现场保留 |
| 完整soak功能 | 99通过、6显式忽略，231.69 s | TMPDIR及真实Database控制fixture使用持久ext4；不是24h/7d/30d长稳 |
| Python launcher/policy | 9通过 | 伪造成功summary、无效整数/阈值、截断与有界流式协议 |
| 全workspace/all-target/all-feature Clippy | 严格通过 | 非完整workspace测试 |
| 固定GCC ARM64全目标/特性交叉 | 通过 | 非原生ARM64执行 |
| 格式/架构/正式文档/完整gate-tools | 通过 | 新模块41/124/33行；工具链、行数及原生架构身份门禁保持 |

dev测试实际产物 SHA256：
`79a260dacd3c1ea6dac884cbfa8c1de08cc849b65b9a7948b883b508204aae0d`。
Rust1.98.1、固定原GCC14.2.0和既定ARM64 musl交叉链；数据/报告为持久ext4，
编译/编译临时文件在独立tmpfs。没有放宽60秒/4 GiB/8 GiB空间门槛。
全soak期间容量最低11,641,413,632 B。Virtual Disk不是物理HDD，账本不是RSS。

## 未关闭

新实现的production真实模型pilot/30对尚未重跑；原c9f652ff正式采样依然性能失败，不改写报告。
外部构建非source阶段的耗时归因/期限传播、完整新组合与五SDK/C ABI/HTTP/MCP、原生双架构/互换、
物理HDD/RSS/尾延迟、质量、安全及长稳仍开放。修复一个假通过判定不等于修复数据库的性能问题。
