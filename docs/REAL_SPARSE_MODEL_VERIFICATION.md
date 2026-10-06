# 真实离线稀疏模型验证

日期：2026-10-06。状态：原生x86-64隔离真实模型功能验收通过；不是完整生产验收。
设计：ADR-0364（固定资产和真实验收）、ADR-0365（实际张量合同）、ADR-0366（规范配置及最小查询内存准入）。
实现`29004c0a`来自`feat/sparse-real-model-acceptance`并继承ADR-0363，本次合入主线。
以下保留分支专项证据；合入后重检见`SPARSE_REAL_MODEL_INTEGRATION_VERIFICATION.md`，不复用旧`aea9abde`基线的组合结论。

## 可复现资产与执行

固定资产清单为`tests/fixtures/sparse-model-assets.json`：模型固定revision、六角色与许可证元数据文件的
官方长度/摘要，以及两架构CPU原生库发布archive的SHA-256。不得用下载结果生成“期望摘要”。
显式准备脚本只在用户调用时联网，把新目录保存在给定持久父目录；失败保留现场，不覆盖已有资产。

```sh
bash scripts/prepare-sparse-model-assets.sh /absolute/persistent/third_party/model-assets
```

命令打印新asset目录。随后在固定Rust/GCC环境执行，两个参数均必须是现有绝对持久路径：

```sh
bash scripts/test-sparse-real-model.sh /absolute/asset-directory /absolute/persistent/test-root
```

测试默认`ignored`，显式执行缺少资产/环境变量即失败，不静默skip，不联网下载。
实际使用的私有模型副本重新核验上游摘要，再流式计算BLAKE3并构造schema 2完整pipeline；
原生库既校验archive SHA-256，又比较实际加载文件与可信archive对应成员的BLAKE3。
模型原件不修改；测试库和备份使用私有持久目录。默认workspace中忽略该项不构成模型门禁通过。

## 已发现反例

`target/verification/adr-0364/real-model-first.log`记录首次执行panic：没有名为`last_hidden_state`的输出。
`real-model-contract-probe.log`进一步记录固定模型实际输出为`logits`、Float32、`[-1,-1,30522]`，
三个输入均Int64且`[-1,-1]`，标准opset为11。旧adapter硬编码错误输出名，且没有对实际opset做准入。
ADR-0365先行设计按合同校验实际metadata并用安全输出查找，保持原有资源/session池和Engine接口。

`real-model-native-fix.log`记录真实推理通过后，公共build API因JSON Value字段排序不同而被原始bytes比较拒绝。
ADR-0366使用现有Provider的强类型规范摘要准入，不比较原始序列化顺序，不放宽语义配置匹配。
`real-model-canonical-fix.log`记录后续构建正确触发查询子池背压：旧字段示例的单extent解码上限超过6.4 GB，
与512 MiB查询配额不相容。先细化设计，再复用Provider唯一公式增加静态最小查询计划准入，
把单extent限制收紧为32 MiB/100,000 posting；总索引posting上限不变，没有增大查询配额或跳过预算检查。

## 已执行结果

固定Rust 1.98.1、原生GCC `/usr/local/gcc-14.2.0`，交叉使用`/base-devp/rust-builder-linux-musl-14.2.0`。
日志保存在`target/verification/adr-0364/`，原始模型及许可证保存在工作区持久`third_party/model-assets/`。

- `real-model-envelope-fix.log`：真实模型专项最终1项通过（47.01秒），包含下述完整功能流程。
  使用模型pipeline `2fe2916fe8e9b8e8dcb43bbfed3d378ff8dfce7d6b21751c600b23d7f2863ef7`，
  x86-64 native library BLAKE3 `1237b3b4730080f918c40b05f5553875e928df450eebae760cf6a4a883a72409`。
- `engine-sparse-envelope.log`：all-feature Engine/config相关19项通过，包括新增规范身份和不可能读取预算的静态拒绝。
- `components-envelope.log`：受影响推理、模型和分页稀疏组件及External构建/故障回归68项通过；1项性能测试显式忽略，不当作通过。
- `clippy-envelope.log`：全workspace/all-target/all-feature strict Clippy通过。
- `arm64-cross-envelope.log`：固定GCC全workspace/all-target/all-feature交叉检查通过，不代表原生ARM64推理。
- `architecture-final.log`、`formal-docs-final.log`与格式检查通过；新增模块各自低于3,000行。
- `negative-missing-arguments.log`、`negative-unconfigured.log`：显式入口参数缺失退出2；强制执行但资产未配置退出101，
  在任何模型/native加载前失败，不静默skip。前三次真实运行失败日志全部保留，最终通过不抹去反例。

## 验收覆盖与开放项

专项包含错误输出名/opset的构造期拒绝与父内存释放、健康单条/不同长度batch、Query/Document、
padding、全量ordinal/weight对拍、期限/预算拒绝和session归还；数值容差固定为绝对2e-4，support集合精确一致。
独立f64标量pooling与原生raw logits对拍只证明同一模型/后端的处理一致性，不是独立模型质量金标。
Engine专项覆盖真实build/activate、tenant隔离、增量/状态upsert/delete、替代generation/rollback、
FullArtifact、重开追平、backup/verified seed/restore及缺少runtime拒绝；必须实际执行成功才能记录通过。

本机资产和受测数据位于`/dev-data`，不把虚拟持久盘称为物理HDD。8 GiB父配额属于明确功能fixture政策，
不是实际native分配上限或RSS测量。原生ARM64、中文/领域金标、质量/吞吐/P99/RSS、长期故障/性能、
原生调用取消、第八槽、完整production profile及合并后全workspace/production/SDK/E2E仍开放。
