# 制品隔离转换年龄与宽限期验证

- 日期：2026-10-08（Asia/Shanghai；日志UTC）
- 先行设计：ADR-0399，547e2a83；旧实现反例与无覆盖细化191b2e6a
- 实现：c4de2038，feat/retention-runtime-spi；以下专项执行时尚未合入，现按INTEGRATION_0400计划合入6135a7fd
- 状态：443项专项、全workspace严格Clippy、ARM64交叉及静态/工具门禁通过

## 交付与边界

原quarantine rename保留generation的旧目录mtime，清扫却按mtime判断独立grace。
真实反例证明刚隔离的老制品会被立即删除。现在普通隔离名称绑定服务端在实际metadata
permit内采样的转换开始时间；uncertain转换在同一permit内分配UUIDv7并使用其毫秒
时间。选择/排序不再读取mtime，成员删除或修改mtime不刷新年龄。

时间是被准入的转换开始，而非设备完成fsync的精确时刻；墙钟倒退会推迟清扫，不承诺
抵抗管理员改时钟/namespace。原Manifest、Catalog WAL、分页格式与公开DTO不变。
原rename算法收敛到一个rustix NOREPLACE helper，固定/动态目标入口共用；目标在准入
后构造，配额拒绝不会先采样或分配目标。时间错误保留ARTIFACT_TIME，冲突不覆盖原目录。
普通转换source metadata同样受治理并拒绝symlink/非目录；只读仍在任何I/O前拒绝。

严格解析固定宽度十进制、大小写/长度正确的hash、非零generation及规范RFC4122 UUIDv7。
旧普通名称、未知/非UTF-8名称和不能证明年龄的目录仅计scanned而保留，不以旧mtime
推断grace。未来时间不提前删除；根symlink/非目录检查不因跳过未知年龄而放宽。

## 真实证据与失败保留

证据目录在本分支持久ext4 target/verification/adr-0399/，不是tmpfs。

| 证据 | 结果 |
|---|---|
| negative.7HKmuNyd | 547e2a83加新增真实publish/旧mtime/quarantine测试；编译和测试实际执行，00:51:46 UTC退出101：purged=1，预期0。保留HEAD、tracked patch、新测试归档/SHA、命令及stdout/stderr；不是编译失败或零测试 |
| checked.PtV7ZBCq | 191b2e6a加工作区实现，提交为c4de2038；443项专项及全部严格/交叉/静态/工具阶段通过，01:09:20 UTC COMPLETE / TERMINAL exit=0 |
| checked.PtV7ZBCq/focused.* | 从实际Cargo JSON选定同一组件测试程序，7项年龄专项0.39秒通过，01:06:13 UTC退出0；源码和原阶段制品摘要均复核，不重复计入443项 |

386项组件：common72，external-sort34+3故障+2 codec+1进程，artifact78，resource-governor67，
retention-paged105+2跨crate，testkit22。另有真实Engine retention27、资源治理22、持久
索引生命周期7与幂等1项，共57，合计443；明确不是完整workspace测试。
显式忽略的性能/模型专项不计通过。排序故障矩阵369.58秒、artifact20.43秒、分页27.85秒
仅是功能执行耗时；曾只读核实sort成员测试线程等待ext4 journal commit，未重启活跃进程。

新7项覆盖旧mtime刚隔离不删除、年龄边界与稳定tie排序、未来/旧/未知/非UTF-8名字保留、
严格名称/UUID解析、配额先于目标构造、原子不覆盖与时间错误分类、uncertain转换不受mtime
影响。组件回归同时覆盖原发布、staging清理和真实exit/SIGTERM/SIGKILL；真实Engine
检验retention构建/恢复与索引回收、重开/备份及幂等，不把私有测试说成公开Retention控制面。

提交前再次复核全部受测tracked+untracked源码SHA及实际组件/Engine Cargo产物摘要通过。
两个实际测试程序SHA256：

- artifact：ecdd84db3a1c670ac0eeff7c0e01235c0b713f5bc42250cb4e1f3bc0d0832cb4。
- Engine：ef8a8b84cf2d4f7c7c06e88365b20b10525a3821703676dd7150ce1df5f69da0。

Rust1.98.1、GCC14.2.0、原ARM64 musl工具链、独占target/TMPDIR、jobs2及8 GiB容量
保护不变。新实现108行，年龄测试225行；架构3000行门禁通过。交叉不是原生ARM64。

## 下一步与未关闭门禁

专项结束时，主线冻结753e4742完整软件链尚在独立执行，不包含本实现；该链随后于
01:14:45 UTC在workspace失败，后续阶段未执行。旧8a7559d4完整通过也不覆盖本修复。
现按先行INTEGRATION_0400计划合入本修复，再按ADR-0400修正阶段夹具并重验新组合；
443项是原分支专项，不是合并后的完整workspace或生产认证。

quarantine全量collect/元数据计费、父内存预准入、有界候选选择、逐成员与合法嵌套树删除、
部分清理重试及专属真实进程矩阵仍须实现。未知年龄的保留债务还需有界maintenance显式
报告；本次不声称旧开发目录已经物理回收或所有清理都受治理。
共通artifact读pin/原子回收claim、公开Retention生命周期/Ready前恢复/历史预算仍开放；
备份全程commit guard未移除。物理HDD/设备断电、双原生/互换、真实模型质量/RSS/P99、
配对性能、安全与24h/7d/30d长稳独立未关闭，production-complete execution_ready=false。
