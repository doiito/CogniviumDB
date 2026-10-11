# Retention可重算run真实配对验证

- 日期：2026-10-11
- ADR：[ADR-0481](adr/0481-recomputable-run-paired-acceptance.md)
- 设计提交：`184e60f7`
- 实现提交：`8b7879ec`
- 结论：测量合同、物理收据及持久盘smoke通过；formal/N未执行，默认保持Durable

## 实现与不变量

`retention-runtime`新增provider-neutral、固定宽的
`RetentionBuildPhysicalObservation`。Paged normalizer先再次验证四表收据与
冻结计划，再以checked算术聚合run、workspace、sync和峰值；未知Provider为
`None`，不是伪零。Engine只把本次成功proof透传到进程内
`RetentionBuildProgress`；同key replay仍为`None`。该字段显式跳过内部Serde，
未进入逻辑收据、Catalog、Manifest、HTTP/OpenAPI、SDK或持久format。

新测量是原`paired_perf`下的独立模块，没有改变ADR-0478的arm、配置或series
语义。两臂最终发布均为Immediate，只改变中间run耐久。父进程为每个actor
保存持久复制耗时、I/O PSI和环境；全新子进程保存wall、VmRSS/VmHWM、
`/proc/self/io`、leaf block stat、受治理Device I/O及物理观察。离线工具关闭
JSON字段集合，拒绝重复key、PID复用、顺序/配置/期限/资源帽/制品身份漂移，
独立重算分位数和固定2,000次配对bootstrap。正式样本始终输出
`default_eligible=false`。

external固定夹具的四表精确收据为：created/verified 68、removed 64、workspace
created/removed 4、owner 4、显式directory sync 8、cleanup parent sync 4。
Durable的file sync为72、skip为0；Recomputable的file sync为4、skip为68。
两臂其余物理计数、数据I/O账本、Manifest、八文件和Ready除策略绑定
`publication_digest`外必须相同；受治理metadata operation精确相差68。

## 软件门禁

| 范围 | 结果 | 关键覆盖 |
|---|---:|---|
| testkit | 35/35 | PSI严格解析、block topology/stat、持久证据工具回归 |
| retention-runtime | 18/18 | checked聚合/溢出、既有SPI与内存所有权 |
| retention-paged | 129/129 | resident零收据、external结构防伪、四表真实构建/发布/重开 |
| Engine build | 31/31，4 ignored | 成功透传、replay None、wire不泄漏、旧0478语义、新0481矩阵 |
| HTTP build response | 3/3 | 固定诊断边界与最大计数仍成立 |
| 离线裁决器 | 8/8 | 完整/顺序/PID/物理计数/metadata/摘要/压力/正式profile反例 |

四个受影响crate的`clippy --all-targets --all-features -D warnings`通过；原
`scripts/check-arm64-cross.sh`以
`/base-devp/rust-builder-linux-musl-14.2.0`和GCC 14.2.0完成全工作区ARM64
检查；architecture、formal-docs、格式和diff门禁通过。工具链为Rust/Cargo
1.98.1与`/usr/local/gcc-14.2.0`。新增/修改文件均低于3,000行。

第一次smoke保留为失败证据：构建本身已成功，但复用的ADR-0478后验验证把
replay key写死为`paired-build`，新actor使用另一key，因而正确得到生命周期
冲突。失败JSONL SHA-256为
`94ceaeac4e1ee9c98ef5153fa5a0c0ba4b07464a8bfa12473edbbe037a8c44dd`。
只参数化测试夹具key、保持旧调用值不变后，在新目录执行，不覆盖原现场。

第二次smoke在`/dev/sdd1` ext4持久盘完成6/6独立actor；JSONL SHA-256为
`1030870191250e12cfc9f5ce79f7de0eb15dab396b6dedf9de5562d431ffac66`。三类均
通过公开build、最终重开、四表查询、同key replay和`Database::verify`，且
物理/受治理I/O恒等式全部成立。external单对wall由1.891194898秒变为
0.592211199秒（约-68.69%），但这只是debug smoke单样本。

## 当前裁决与开放门禁

smoke启动时`I/O PSI full avg60=4.71%`，系列中升至7.03%，超过冻结的5%；
主机还是非独占WSL2 Virtual Disk。离线输出因此为
`io_pressure_eligible=false`、`numeric_candidate_pass=false`和
`default_eligible=false`。没有执行普通production干净程序的三类各30对，
也没有因单样本调整阈值、轮次、deadline、fan-in或资源帽。

默认继续是Durable。尚需一次冻结干净production artifact的180 actor formal，
然后才可进入目标物理HDD cold/warm/mixed、独占主机、原生x86-64/ARM64、
双向互产互读、规模/RSS/P99、前台干扰、设备断电、完整最终发布故障、安全、
fuzz、长稳及全L3/N。以上完成前`execution_ready=false`；本轮未上云、合主线
或发布。
