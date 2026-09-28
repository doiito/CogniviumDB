# Format 1.3 规模、RSS 与持久介质验证

日期：2026-09-28
状态：x86-64默认百万production持久盘门禁通过；物理HDD、长期分布与原生ARM64仍开放

## 已实现合同

- 输入由可重放生成式 `IndexDeltaSource` 提供，不预存全量向量；构建与打开/查询分别在新子进程运行，避免进程
  `VmHWM` 被其他 case 污染。
- Engine 的既有权威来源扫描生成常量空间 `ExternalBuildProjection`。通用投影绑定 source count/bytes、tenant 与
  Resource ID 总字节/最大字节；向量私有摘要覆盖提交序号、键、操作及规范 FP32 bit。
- format 1.3 的 source run、locality sort、Point Route、Partition Directory、FP32 与量化数据计划全部使用同一冻结
  投影。无投影时仍按协议最大键长保守规划并允许失败关闭，不使用观测均值或数据集常量。
- Builder 在真实消费来源时重算完整投影；任一记录、bit、顺序或 shape 漂移都会在发布前失败。每个 run emitter、
  workspace writer 和 final writer 继续独立执行字节硬帽。
- 父门禁采集进程 RSS/HWM、CPU、fault、`/proc/self/io`、workspace、Device I/O governor、共享容量及叶设备 sector；
  只有正式百万形状、clean tree、独占主机、明确 cold/warm 协议、可证明的物理旋转介质和非零读写 sector 同时满足，
  才能产生 `physical-hdd-candidate`。

## 2026-09-28 干净提交 smoke

原始报告：[2026-09-28-format-1-3-scale-smoke.json](performance-reports/2026-09-28-format-1-3-scale-smoke.json)，
SHA-256 `4e76d1972f5b1da314ef270daad92bbd550900073ee161d421da860e0a6b1cfe`，绑定提交
`473911dadea34517e4de2afcc98d3a4f3bf68b92`，`source_dirty=false`。形状为 2,000×64、4 partitions、256
训练样本、2 iterations、5 queries；该缩小形状只验证编排和合同，报告明确标记 `smoke-only`。

- profile/plan/build 分别为 11.0912 ms、0.1622 ms、2.4657145 s；发布恰好六个文件，共 815,053 B；
- source/output 均为 2,000，scratch 峰值 2,204,941 B，workspace 峰值 2,785,607 B，全部 scratch 被回收；
- build 子进程 RSS 增长 2,547,712 B，HWM 12,720 KiB；打开/查询子进程 RSS 增长 2,555,904 B，
  HWM 12,184 KiB；
- FullArtifact 打开 36.5879 ms；5 个查询 P50/P95/P99 为 18.9074/18.9775/18.9775 ms，查询内存峰值
  9,282,988 B、结束 used=0，稳定结果摘要为
  `19f98cff2f51be10db9679fae393919f67e0cdd2b5f505117ab5046b85394811`；
- 叶设备记录 29,224 个写 sector、0 个读 sector。环境是共享 WSL2 `Virtual Disk`，cache 未控制、主机非独占，
  因此这些延迟只证明 warm 持久文件路径，不是物理 HDD 吞吐或延迟证据。

## 2026-09-28 默认百万 production 结果

原始报告：[2026-09-28-format-1-3-scale-1m-x86-64-persistent-ext4.json](performance-reports/2026-09-28-format-1-3-scale-1m-x86-64-persistent-ext4.json)，
SHA-256 `e970377d9b198730274d412e70a232269e28ece4612d94e3fc66e4d0b4d82b7a`，绑定提交
`9fcfb01a2439db16b8c131ffc607dbb373822487`，`source_dirty=false`，validation tier为`persistent-scale`。
正式形状为1,000,000×64、256 partitions、100,000训练样本、12 iterations、`nprobe=8`和30 queries。

- profile/plan/build分别为1.207秒、0.047毫秒和134.313秒；57个初始spill run经2轮merge发布恰好六文件，
  合计412,120,644 B；source/output均为1,000,000；
- scratch峰值1,221,302,002 B，workspace峰值1,509,641,027 B；Runtime逻辑内存峰值1,313,391,872 B，
  build子进程HWM增长35,475,456 B，结束后Runtime与capacity reservation均为0；
- FullArtifact reopen为59.728秒；30次查询P50/P95/P99为90.816/236.411/503.869毫秒，查询内存峰值
  10,039,180 B且结束为0；全部self-hit top-1正确，稳定结果摘要为
  `758008216ec9e41aec5e787ae382ff660621c8cc8eb9f34407451b3ac99f8dc2`；
- query source读取678,056,895 B/7,315 calls且0错误；叶设备观测3,736个读sector与3,640,232个写sector。
  设备仍是共享WSL2 `Virtual Disk`、cache不受控、主机非独占，所以报告明确拒绝物理HDD认证；
- workspace另记录48,056,587次scratch read calls和15,134,540,756 B读取。该基线暴露的小调用放大已由
  [ADR-0329](adr/0329-governed-artifact-run-read-buffer.md)的软件A/B门禁关闭，结果见下一节。

## 2026-09-28 受治理顺序缓冲 A/B

优化报告：[2026-09-28-format-1-3-scale-1m-buffered-x86-64-persistent-ext4.json](performance-reports/2026-09-28-format-1-3-scale-1m-buffered-x86-64-persistent-ext4.json)，
SHA-256 `5ea70eb401069391c53fd0acd1e2b962e57562e3bc964be90f07d0671d86f698`，绑定提交
`492148b736d330c1608bfae3bc68acd8a77f944c`，`source_dirty=false`。形状、production profile、持久ext4根和
功能参数与上述基线相同。

- artifact merge、run验证及两个typed replay共享同一受计划约束的读取缓冲；持久format 1.3没有变化；
- scratch read calls从48,056,587降至87,628，减少99.8177%，read errors仍为0；logical read bytes增加
  0.4973%，由有界顺序预读产生；
- build从134.313秒降至105.249秒，改善21.639%；reopen从59.728秒降至55.445秒；
- 六文件长度与BLAKE3逐项完全相同，总计412,120,644 B；self-hit结果摘要完全相同；
- Runtime峰值1,313,391,872 B、workspace峰值1,509,641,027 B、query memory峰值10,039,180 B均未增加，
  build RSS/HWM增长为35,405,824 B，结束态资源全部归零；
- 查询P50/P95/P99为91.196/133.649/141.782毫秒。单次共享主机上的reopen和查询波动不外推为稳定性能收益。

该A/B关闭scratch小调用放大优化门禁。设备仍为共享`Virtual Disk`，cache未受控、主机非独占；它不关闭物理HDD
cold/warm/mixed或长期分布门禁。

## 执行入口

正式百万规模使用 production profile，并只指定持久根和一个尚不存在的报告路径；其余参数采用 1,000,000×64、
256 partitions、100,000 训练样本、12 iterations、`nprobe=8`、30 queries 的默认值：

```bash
COGNIVIUM_FORMAT_1_3_SCALE_ROOT=/persistent/cognivium-vector-scale \
COGNIVIUM_FORMAT_1_3_SCALE_REPORT=/persistent/reports/format-1-3-scale.json \
cargo test --locked --offline --profile production \
  -p cognivium-index-vector-paged --test format_1_3_scale_performance \
  format_1_3_million_scale_rss_and_persistent_media_gate -- --ignored --exact --nocapture
```

物理认证还必须显式设置 `COGNIVIUM_FORMAT_1_3_SCALE_CERTIFY=1`、
`COGNIVIUM_FORMAT_1_3_SCALE_HOST_EXCLUSIVE=1`、`COGNIVIUM_FORMAT_1_3_SCALE_CACHE_STATE=cold|warm` 和可审计的
`COGNIVIUM_FORMAT_1_3_SCALE_CACHE_PROTOCOL`。条件不成立时门禁必须拒绝，不能降级为普通通过。

## 尚未关闭

- 百万形状的长期RSS、构建与查询分布；单次成功不能替代分布；
- 真实物理 HDD 的 cold、warm、前台查询与维护干扰矩阵；
- 原生 x86-64 与原生 ARM64 分别生产、互读同一格式的规模报告；
- 领域金标 Recall/NDCG；合成自命中只验证数据路径正确性；
- 长期 coverage-guided fuzz。确定性格式变异门禁已关闭，但不能替代长期 fuzz。
