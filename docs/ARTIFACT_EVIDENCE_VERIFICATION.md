# Artifact-Evidence 版本绑定验证记录

- 日期：2026-09-14
- 设计提交：`474fcb1`
- 实现提交：`2355000`
- 适用设计：[ADR-0133](adr/0133-version-bound-artifact-evidence-reference.md)

## 已验证语义

- `EvidenceInput.artifact_id`可选；旧JSON、WAL与备份没有该字段时保持兼容。
- 强绑定写入从tenant-local当前文件权威解析Artifact，核对live状态、payload kind、URI与内容摘要。
- Observation与Evidence持久保存相同的`artifact_id/artifact_version/artifact_system_from`不可分割值。
- ingest非法引用只形成带`INVALID_ARTIFACT_REFERENCE`的Rejected Observation，不形成Evidence或Claim。
- promotion重新解析当前Artifact；审核期间update/delete造成的版本漂移在WAL前以Conflict拒绝。
- Artifact后续update/tombstone不改写旧Evidence；顺序恢复仍按Evidence提交时的Artifact版本验证关系。
- Evidence关系query可过滤/投影`artifact_id`、`artifact_version`与`artifact_system_from`。

## 正确性、恢复与E2E证据

定向测试：

~~~text
cargo test --locked artifact_evidence --lib
4 passed; 0 failed

cargo test --locked api::tests::artifact_bound_evidence_is_validated_and_persisted_end_to_end --lib -- --exact
1 passed; 0 failed
~~~

覆盖正确版本绑定、绑定字段篡改、缺失、跨tenant、非Artifact、已删除、URI/digest不匹配、review后
版本变化、旧JSON、关系query、checkpoint、restart以及backup/restore。正式进程E2E在57个既有提交完成
range checkpoint、backup、verify与restart后，以恢复出的Artifact创建第58个强绑定知识事务，并查询确认
`artifact_version=1`、`artifact_system_from=4`；随后继续验证memtable历史、TTL、Outbox/Audit与再次重启。

~~~text
./scripts/test-e2e.sh
SOURCE PRESSURE E2E PASS
E2E PASS（包含 version-bound Artifact evidence）
~~~

## 完整工程门禁

以下命令均在实现提交内容上通过：

~~~text
cargo test --locked --workspace --all-targets
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo build --locked --profile production --workspace --all-targets
./scripts/check-client-sdk.sh
./scripts/check-client-abi.sh
./scripts/check-architecture.sh
./scripts/check-formal-docs.sh
git diff --check
~~~

全量测试还覆盖索引故障矩阵、storage/WAL/checkpoint、备份完整性、旧格式读取和所有Provider contract。
SDK门禁覆盖Rust、Go和Java 8；C ABI门禁覆盖operation manifest、C11/C++17 header、共享/静态consumer及
ASan/UBSan。该变更没有改变C operation ID或ABI布局。

模块行数：

- `src/engine/artifact_evidence.rs`：204行；
- `src/engine/artifact_evidence_tests.rs`：301行；
- `src/engine.rs`：929行。

全部低于3,000行硬门禁。

## 性能、HDD与架构结论

新增热路径只在显式`artifact_id`存在时执行一次当前Artifact authority point read，且只保留一个
`ResourceObject`与一个小型绑定值；不增加全量扫描、反向关系map、CRC/codec实现、SIMD分支或新的
I/O backend。因当前主机为共享虚拟设备，且该功能没有可裁决的HDD算法A/B，本轮没有在`/tmp`或
warm虚拟盘上生成伪物理性能结论。

持久格式继续使用canonical JSON数值和字符串，不含native struct、`usize`或主机endian字段；新增代码
无`unsafe`、intrinsic或架构条件分支。仓库已有原生x86-64/ARM64阻断CI，但本实现提交尚无两侧实际成功
run，因此该发布认证继续开放，不能由本机x86-64或交叉编译替代。

## 尚未关闭

- Artifact保留策略worker；
- 法规物理擦除、legal hold与backup删除证明；
- 对持久字节注入绑定篡改的独立进程退出/恢复矩阵；
- 当前提交的原生x86-64/ARM64完整功能与E2E结果。
