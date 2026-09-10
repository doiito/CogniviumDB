# WAL v2 校验头与旧格式切换验证

状态：ADR-0055 实现后的验证进行中；全产品仍为 Production Preview。

## 模块与兼容契约

frame 独立拆为 header/version、decoder、vectored/fault writer；Manifest 声明段版本，decoder 先验证完整头 CRC，再使用长度。header 的 sequence、Manifest coverage/帧数和 Engine payload ordinal 逐层核对，sealed CRC/BLAKE3 仍为单遍读取。共通 CRC 内核保留 x86-64/ARM64 的运行时调度和 portable authority；28 字节短头不保证每次实际使用向量指令，最终成本以实测为准。

新建使用 Manifest/frame v2。合法 v1 open 和幂等重放不升级，首次新业务提交先复用原子轮转发布 v2 Manifest/current。旧 sealed 保留，非空旧 current 封为 v1，空 current 不新增 descriptor。升级错误/unwind 同样隔离 live writer，重开按持久旧/新 Manifest 恢复，孤儿不覆盖。CLI 公开已有三个元数据预算，指标显示两类版本和旧 sealed 数。

完整 v1 头后不完整 payload/marker 返回非重试 `WAL_LEGACY_TAIL_AMBIGUOUS`，不猜测截断。已切换库不能交给旧 writer 原地降级；只能停止后恢复升级前验证备份。FORMAT/CURRENT、业务 record、Base/Run/索引格式不变。

## 正确性与故障门禁

- 独立 bitwise IEEE 和固定 v2 字节 oracle；完整头 256 bit 翻转、长度伪装、0/最大序号、错序/重复/错段、空/64 KiB/64 MiB、短读/Interrupted/未对齐以及合法尾部 every-byte。
- 26 种非法 Manifest，v1 缺省字段、未知/缺失/不匹配版本、sealed 尺寸/coverage，open/inspect 错误后 WAL namespace 逐字节不变。
- 九种旧 sealed/current 布局；13 升级点 × 两类 Error/unwind × 三种布局，连同模拟旧 Manifest 分支检查头、旧文件和孤儿跳号；所有原追加/轮转/初始化/恢复故障测试保留。
- 升级成功后的首次 v2 业务帧另覆盖全部 10 个追加位置 × Error/unwind × 空/非空旧 current，共 40 个组合；保留旧前缀、已发布 v2 边界和完整/部分帧的重开语义。
- 独立进程新增 26 个升级 exit、26 个旧 namespace 分支及 20 个首次 v2 追加 exit；保留原 39 exit、13 旧 Manifest 与 12 组真实 HTTP、进程内核锁门禁。进程 exit 不是硬件断电。
- 固定旧业务 payload 经独立 v1 编码，Raw/adaptive × Off/On × 空/非空 current 验证两种 CLI CRC、历史、原键和备份重开；实际旧提交 `3bc7c7e4275966c463da8f0452c25e3284d5ea40` 的默认 writer 须先通过旧夹具，再拒绝 v2 空/部分/完整 current，WAL 不变。
- 两个原生 quality、audit 和双向多段 v2 WAL/v5 Base 备份为最终提交硬门禁，不以模拟或交叉编译替代。完整结果与确切 CI SHA 在运行结束后追加。

## 性能边界

新 header 每帧多 12 字节，一次额外 28 字节 IEEE CRC，不增加每笔 sync_data、额外 payload 副本或 sealed 全文件扫描。Raw/Off/positioned I/O 默认保持不变；不因理论收益启用 io_uring/Direct I/O。

独立 header CPU 消融使用实际 header 函数和同 CRC 策略的旧 header 构造，安全语义不同，不能称字节相同 A/B。磁盘基准 schema v2 对照相同 v2 字节三写/实际 vectored strict 追加，另测 v2 轮转、v1 切换、恢复同步 open、只读 verify；30 样本，正确性检查在计时外，保留配对区间、进程读写与源码状态。历史 v1 报告不重写。

持久 Virtual Disk/ROTA=1 不能证明真实物理 HDD；热 OS cache、共享宿主、进程 I/O 不能冒充冷盘、独占设备、物理写放大。真实 HDD/ARM64 性能、默认 64 MiB 大量段、ENOSPC/延迟写回/断电、并发 P99、备份发布耐久性、WAL GC、全进程恢复预算和长期债务仍独立待验。
