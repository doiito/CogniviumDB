# Retention Go/Java切换专项验证

- 日期2026-10-10；先行设计/公共surface反例7f397eb1，生产实现08bc09f8
- Go请求持久化补充设计/反例a60a194d，最终实现及实际组合cefa4dce
- 本单元L1/L2通过；未合主线/未发布；完整产品execution_ready=false

## 实现与合同

[ADR-0451](adr/0451-retention-go-java-switch.md)冻结模块、显式CAS与验证边界。
Go独立models/switch/json模块，Java独立不可变Request/Limits/Codec，Client
薄接线，均复用原固定endpoint、单次传输、key/options与有界原收据/错误内核。
Go构造器与getter复制CAS，调用前snapshot；零值/nil request拒绝。Java nullable
BigInteger构造参数显式表示首次激活，null request拒绝，with方法不修改原对象。
两语言共同fixture验证精确u64MAX、完整六limits及默认值，rollback拒绝null CAS。

Go持久化原请求不能遗漏私有CAS：标准JSON接口显式编码expected_active及全部
limits，严格解码4KiB帽/闭合字段/重复/Unicode/精确整数/预算，成功才原子替换
receiver。补充设计先取得旧实现丢失CAS的真实反例，再实施，不能通过反序列化
绕过显式语义。Wire响应4096B、成功2048B及更小配置、原期限/GetBody=nil/无自动
重试不变；原APIError/ServerError细节保留，切换错误不伪造build进展。
新增Java合同已接入check-client-sdk.sh；Go/Java包README补充使用与恢复边界。

## 冻结身份与终态

证据根为分支target/verification/adr-0451.*，保留源HEAD/tracked源码、runner/
工具/fixture/实际程序SHA、命令、stdout/stderr、阶段wall及终态。冻结期间未
修改HEAD/源码/文档，观察超时未重启；审批等待不计执行时间。

| 证据根后缀 / 源码 | handle / UTC终态 | 结果 |
|---|---|---|
| baseline.DfzQdb4S / 7f397eb1 | 30049 / 08:57:19 exit0 | Go/Java公共surface各实际exit1，runner预期反例通过；编译成功 |
| l1.2O62hhvM / 08bc09f8 | 33119 / 09:04:16 exit0 | 新Go合同与Java106具名合同通过 |
| persistence-baseline.mjOo0dc6 / a60a194d | 58571 / 09:06:10 exit0 | 精确Go持久化用例实际exit1：旧JSON只有Limits，遗漏CAS |
| l2.owxSiY4a / cefa4dce | 50807 / 09:15:09 exit0 | 全组件、直接消费者、strict/default/static/原cross及真实四进程链通过 |

原反例原样保留，不作为通过行为计数。验收后summarize.sh首次仅因TLS终态
文本期望写成exit=0而退出1；改为实际TERMINAL exit=0后统计成功，未重跑产品。

## 不同用例与实际流程

| 范围 | 不同有效用例 | 新增 / 相关 |
|---|---:|---:|
| Go全部组件 | 176 | 76 / 100 |
| Java具名合同与实际TLS | 400 | 106 / 294 |
| 实际switch/write/read/core进程链 | 4 | 1 / 3 |
| 合计 | 580 | 183 / 397 |

Go普通与race具名leaf列表一致，父子去重；race不再相加，1项未配置live跳过不计。
Javaread89/write120/switch106/TransportReplay1/SPI13/HTTP1Codec53/Socket11/
Deadline3/TLS4，共400；原ClientContractTest main另通过，不臆造内部覆盖数。
93个Java class严格--release8/-Xlint:all/-Werror编译且major52；不等于Java8
原生运行时通过。TLS证据target/client-sdk/tls.aBguCAXM含可信/域名错误/不可信/
阻塞写取消四项，原证书/类/命令/终态绑定。全部四项ignored进程测试均exact显式
执行各1项；普通ignored、编译和cross不作为行为覆盖。

新切换实际2.05秒：Go代1/2提交2..8，Java代3/4提交9..15；错误CAS409后同key
纠正成功，旧代Retired时原Active收据重放、回滚及limits漂移CONFLICT。每客户端
read-only/tenant-manager两操作403，观察使用独立read-key，不扩大manage权限。
Go完整原请求JSON实际保存/恢复；TERM后六份原收据保持state/commit/trace且
replay=true，审计14提交subject=go-java-switch-manager及七操作循环一致。
最终runtime/active代3、head15、一Active/三Retired，离线重开verify通过。
原写1.46秒、读0.94秒、Java core持久读回0.79秒；这些功能wall不是P99或性能认证。

## 程序与成本

| 实际程序 | SHA-256 |
|---|---|
| Engine test | 95588d67363bf6e26ab70b40987a625f340a6b2a97907cd9889e19734593fd04 |
| daemon（复用0449 joint all-features程序） | d5248a1478b9d9e2bd984d9a1214799b109578db0a0da0ac91ba9a5aad3b15b5 |
| Go switch live | a5d63de461226abf304f80fb9ca557ce3e3bfcffe01c1e854db67fb85034b3c3 |
| Go write live | 30f6b209db8e53b2d21cb13c695418336fc827a9c0bfc22706ba98aadbbee3bb |
| Go read live | 6ce0e0deaedd605be7d3d75b3ed984f062f24d159533bfab6f428bb9c60484b1 |

实际Go程序留在证据目录；93个Java类逐文件SHA及classes.tgz原件保留。
summarize.sh核实普通/race leaf、具名Java/TLS/精确进程列表，绑定统计脚本与
列表SHA；Engine/daemon gzip和Java归档逐成员解压SHA核实。生产Rust空差异
证明仅新测试harness，不重新构建daemon或重跑原Engine算法矩阵。

Engine编译49.23秒/guard50.054秒；root strict10.66/11.038、default8.95/10.039、
cross9.87/11.038。Go176执行0.165秒；Go vet/race、新旧实际程序和Java传输
直接消费者全部通过。Rust1.98.1、固定GCC14.2.0/原musl链、jobs2/incremental0、
8GiB保护及持久ext4 TMPDIR不变。Virtual Disk不是物理HDD，cross不是原生ARM64。
未清盘/上云/改main用户.gitignore，其SHA仍为
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

## 下一批次与开放项

五SDK/MCP的register/build/fail/activate/rollback均已专项接线。现有常规
verify/client-sdk-e2e入口尚未调度这些显式Retention进程合同，下一单元先设计
统一的source-bound组合门禁，再执行稳定批次L3；不能把手工专项当自动门禁。
独立公开catch-up/scrub/reclaim、长稳预检/历史慢尾、新L3/production、最低运行时、
原生双架构/互换、物理HDD、30对/模型质量/RSS/P99、故障/安全/fuzz/长稳仍开放。
