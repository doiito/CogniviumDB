# Retention可重算run真实配对验证

- 日期：2026-10-11
- ADR：[ADR-0481](adr/0481-recomputable-run-paired-acceptance.md)
- 设计提交：`184e60f7`
- 实现提交：`8b7879ec`
- formal冻结源码：`f281ffea445fd2fff41b0ee157f7accb316c6a50`
- 结论：软件与180 actor production formal完整；数值候选被拒绝，默认保持Durable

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

## Production formal

在源码、runner、shape、阈值和资源帽冻结后，从干净提交`f281ffea`构建普通
production lib-test。Cargo流证明`opt-level=3`、`debug_assertions=false`、
`overflow_checks=true`、默认features及Rust/Cargo 1.98.1；实际程序SHA-256为
`39a8f3848e54a6bcf8f400cff5242dd51d597405ade474acd2f4b75df2906533`。
三类各30对、AB/BA交替共180个不同PID全部退出0，185帧series完整，runner
用时141.15秒。180次均通过公开build、最终Store发布/重开、Ready WAL、四表
查询、同key replay、FullArtifact和`Database::verify`。

| case | Durable P50/P95 | Recomputable P50/P95 | 配对均值变化95% CI | wall门禁 | VmHWM门禁 |
|---|---:|---:|---:|---:|---:|
| empty | 201.779/267.356 ms | 229.355/317.614 ms | -4.58%～+34.26% | 失败 | 通过 |
| linked-resident | 207.674/276.486 ms | 208.337/292.786 ms | -9.46%～+28.72% | 失败 | 通过 |
| linked-external | 1,864.888/2,174.704 ms | 609.943/765.585 ms | -69.33%～-64.96% | 通过 | 通过 |

每个external样本的物理收据都完全一致：created/verified 68、removed 64、
workspace/owner 4、directory sync 8、parent sync 4、live峰值17个文件/14,800
字节；Durable/Recomputable仅有file sync 72/4和skip 0/68的预期差异。
受治理metadata operation为1555/1487，其余账本、最终八文件和语义输出逐对
相同。三类Durable/Recomputable的VmHWM P95分别为23,625,728/23,543,808、
24,334,336/24,469,504、25,559,040/25,559,040字节，均通过4 MiB门槛。

正式运行启动前`I/O PSI full avg60=0.00%`，运行中最高30.60%，超过冻结的
5%；主机也是非独占WSL2 Virtual Disk。因此离线工具正确以退出码2给出
`io_pressure_eligible=false`、`numeric_candidate_pass=false`和
`default_eligible=false`。这份退出码2表示完整有效series未获得数值资格，
不是解析、actor或正确性失败。逐样本固定证据见
[retention-recomputable-paired-0481.json](evidence/retention-recomputable-paired-0481.json)。

证据SHA-256：Cargo JSON
`941d5d0b4200d2c5295fb32da1ac88dca8b4fe48e0d37f4a28e851230b9e6d42`；
原始formal JSONL
`b28b37031aead0eff344970828c3dde3f7a68142c49d1703b356a5a0fb7d745a`；
runner stdout
`e05c43f9cccd47bc8820cf4131905413040748d5bf1c5a2f315e991873d05485`；
离线输出
`1caf937ceda492aef6c2aceba828b3f6fc4c02261fa7f12e30be64977f3ba457`。

## 当前裁决与开放门禁

smoke与formal都保留原始结果；formal没有因高压、控制组失败或external通过
而删除样本、调整阈值、轮次、deadline、fan-in或资源帽，也没有自动重跑。
它关闭“本机普通production 30对未执行”缺口，但没有获得本机数值候选资格。

默认继续是Durable。尚需目标物理HDD cold/warm/mixed、独占主机、原生
x86-64/ARM64、
双向互产互读、规模/RSS/P99、前台干扰、设备断电、完整最终发布故障、安全、
fuzz、长稳及全L3/N。以上完成前`execution_ready=false`；本轮未上云、合主线
或发布。
