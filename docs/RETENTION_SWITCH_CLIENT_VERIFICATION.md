# Retention Rust SDK/MCP切换与严格输入专项验证

- 日期：2026-10-10；先行设计9b9840d8 / [ADR-0449](adr/0449-retention-switch-clients-and-strict-mcp-input.md)
- 生产实现53321192；最终受测源码ffd7a556（最后修正仅测试合同）
- 本单元L1/L2通过；未合主线/未发布，`execution_ready=false`

## 交付与范围

Rust SDK提供显式activate/rollback及with_options，导出原SwitchBody/Limits，
复用原单次有限传输、原key/options/2048B收据校验；映射原请求后做静态校验，
精确u64/null/limits不转浮点。MCP两项工具默认off且destructive，必填显式CAS
与稳定key、闭合参数和原默认资源上限；输出ID/commit为十进制字符串，不
透传任意错误详情或伪造build进展。用法见[管理客户端](RETENTION_MANAGEMENT_CLIENT.md)。

生产stdio新StrictJsonLineReader完整预检frame后才暴露给rmcp，拒绝重复解码key
（含转义等价）、畸形JSON/UTF-8及shape超限；原字节/深度/节点数值不扩大。
形状visitor不生成第二份Value，字符串中的provider options_json原样保留。
按需fallible帧buffer加固定8KiB读取buffer和有限key集合，不宣称全进程硬
内存配额/RSS认证。整个envelope现也受原shape cap，非法frame取消连接；
之前提交的合法事务不因此回滚。嵌入者须使用严格reader，Value不能发现已经
被调用方丢弃的重复字段。两项旧byte-reader恢复用例只证明旧byte接口。

Engine/HTTP生产逻辑/WAL/Storage/持久格式与依赖未改。Python/TS/Go/Java切换
helper尚未接线；新输入扫描有成本，不声称吞吐加速或完整安全认证。

## 执行、失败与终态

证据均在功能工作树target/verification；每轮保存冻结HEAD/源码/命令/runner/
程序SHA、stdout/stderr及归档。确认具体handle终态后才编辑，不重启活跃链。

| 目录 / 源码 | 实际结果 |
|---|---|
| `adr-0449.counterexample.ZAsipToB` / 4b45a578 | 81075，06:55:58 UTC exit101；旧MCP工具未注册，0通过/1预期反例失败 |
| `adr-0449.l1.bUq7kNVm` / 53321192 | 14931，07:04:53 UTC exit101；SDK测试模块路径错误，行为未执行 |
| `adr-0449.resume.1t8JVkzp` / af341d1d | 40761，07:09:24 UTC exit101；SDK新7/MCP新6通过，frame6通过/1失败 |
| `adr-0449.l2.xtl4hXlk` / 6184ff28 | 99626，07:19:26 UTC exit101；原frame边界通过、client lib6/golden1通过；HTTP6均在bind PermissionDenied失败，其他未执行 |
| `adr-0449.l2-resume.eAnjJmba` / 同6184ff28 | 89667，07:45:39 UTC exit1；获准沙箱外续跑，SDK41/MCP61通过、strict/default/static/原cross通过；新实际switch失败，原write/read两链通过 |
| `adr-0449.http-fix.ryNRVXfc` / ffd7a556 | 63510，07:51:31 UTC exit0；诊断4、新switch及旧write/read实际进程三链、root strict/原cross/static通过；未变SDK/MCP/实际服务程序按差异与SHA复用 |

frame失败输入`[1,2,3]`正好7字节，错误地期望原7字节cap拒绝；6184ff28仅将
超限夹具改为9字节，原cap未变，另有精确容量/边界正例。原SDK路径改为明确
path属性。两者不是产品算法失败或放宽限制。

首轮真实switch已拒绝第一个重复CAS进程，但用Retention专用检查器检查通用
readiness，额外要求未承诺的no-store，因而失败。ffd7a556只分离普通端点
检查器；Retention仍必须no-store，普通检查仍强制协议1、精确长度/上限及
安全错误诊断。新边界负例覆盖缺失协议/长度、长度漂移/超限、非法JSON及
错误脱敏；没有改变服务端头、任何期限或费用。失败现场日志以0600原handle
尾部保留，不打印或公开上传原日志。

沙箱外续跑复用原编译产物和已通过7项，未重新开始全链；授权等待不计测试
执行成本。测试合同修正后仅补受影响诊断/三进程链及strict/cross/static，
没有重复SDK/MCP模块。原所有失败及终态保留。

## 不重复覆盖与程序身份

最终summarize.sh实际执行校验：**109不同用例通过，22新/87相关**。
SDK41 + MCP61 + root诊断4/实际进程3；新增为SDK7、MCP工具6、严格frame7、
诊断1及新switch进程1。L1/精确子集/重复运行的旧两进程不重复加。
client live_service未配地址明确未执行；独立process_performance为ignored N
门禁未执行，main测试程序0用例只算编译。inventory不冒充行为覆盖。

三种真实原始重复输入（CAS、转义等价CAS、嵌套limit）均关闭MCP且无响应，
catalog revision2/无Active/实际业务head3不变；若先Value解析会丢失重复并
允许首次激活。后续合法切换正常提交，SDK/MCP交叉收据、bad CAS同键仍可用、
权限/tenant/默认off、commit4/7/8实际subject审计、Retired原收据、TERM重启
后三份原收据和离线verify全部实际执行。三个嵌套拒绝不另算三个独立case。
成功/错误/请求帽、最后结果完整大小、单次不确定发送、原key/request/deadline
均有组件正负合同；原256帧/2048请求stdio门禁规模保留。

实际程序SHA-256，归档已独立解压校验；所有SDK/MCP测试程序也逐项核对归档：

```text
Engine 2ef666582da7afcc58bd0d135d94f5edf5d119e7f8dfb94d00ce122356e16cc2
daemon d5248a1478b9d9e2bd984d9a1214799b109578db0a0da0ac91ba9a5aad3b15b5
MCP    1cd5627c0c6ca11663941242dae574f05babcca99d2c838fe69bfdd7b51b0013
```

SDK/MCP102来自6184ff28冻结程序，最终software-reuse.diff证明至ffd7a556其
源码/测试/依赖不变，程序SHA/归档另核对。daemon/MCP实际服务程序同样未变。
native/http-production-reuse.diff为空；0448/0446原生/HTTP及99进程/60 WAL
证据保持历史绑定，不计本轮109，不声称本轮重新执行完整数据库故障矩阵。

## 成本、环境与剩余

Rust1.98.1、GCC `/usr/local/gcc-14.2.0`、原
`/base-devp/rust-builder-linux-musl-14.2.0` cross脚本，jobs2/incremental0、
8GiB保护与持久ext4 TMPDIR不变。共享/dev/sdd1为Virtual Disk，不是物理HDD；
cross不是原生ARM64。未清盘/上云/改main用户.gitignore。

稳定模块MCP/SDK编译26.32/11.47秒，guard27.040/12.038秒；
首轮root/联合服务编译52.31/48.63秒，最终root修正编译40.00秒，guard41.044秒；
最终root strict10.23秒/cross9.33秒，guard11.042/10.037秒。新switch/旧write/
read实际执行2.03/1.29/0.60秒；编译不混作测试或性能采样。
中间全树格式过程曾在共享I/O等待，最终局部格式检查通过；没有杀其他任务。

下一步先设计其他语言四SDK的切换接线；独立公开catch-up/scrub/reclaim、
历史慢尾/长稳预检、稳定批次L3/production及性能/RSS/P99、原生双架构/互换、
物理HDD、安全/fuzz/长稳仍开放。当前单次进程通过不关闭历史超时根因，
本单元不是合主线/发布或全产品生产级完成证明。
