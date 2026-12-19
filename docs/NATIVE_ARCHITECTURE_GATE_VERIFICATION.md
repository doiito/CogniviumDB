# 双原生架构质量门禁验证记录

日期：2026-09-15  
最新状态核验：2026-09-22
设计：[ADR-0175](adr/0175-native-dual-architecture-quality-gate.md)、[ADR-0205](adr/0205-graph-v2-native-cross-architecture-artifact-gate.md)、[ADR-0232](adr/0232-generation-scrub-native-interchange-gate.md)

## 门禁结构

`quality-x86-64` 与 `quality-arm64` 在产品编译前同时核对 `uname -m` 和 Rust host triple，并显式执行
workspace/all-targets/all-features 的 strict Clippy、test 与 production build。两侧还执行相同 SDK、
C ABI、故障、默认/压缩/portable CRC HTTP E2E并各自产生备份。两个下游 consumer 在读取对端制品前
再次证明目标原生架构。交叉编译或模拟器结果不满足本门禁。

ADR-0205 在同一 DAG 中增加 Graph Analytics V2 专项 producer/consumer。两个 quality job 分别通过正式 external
workspace 与 LocalArtifactStore 产生固定输入的六文件分页 generation；两个对端 consumer 要求本架构与来源架构的
Manifest digest 相同，再执行 Manifest/文件强摘要验证、四数据文件全页语义 scrub，以及 PageRank、PPR、WCC、
Louvain、Leiden、degree 和 similarity 查询。consumer 显式使用 portable CRC backend，但 producer 的字节格式不得依赖
x86 PCLMULQDQ 或 ARM CRC runtime dispatch。

ADR-0232再增加Generation V2与渐进scrub专项bundle。两个quality job都必须通过正式generation builder、Merkle sidecar与session产生停在payload叶1的cursor；对端consumer先验证完整树摘要和CURRENT，再从叶1继续到完整周期并上传方向性receipt。该门禁覆盖通用backup和package fixture不包含的generation Manifest、sidecar及cursor wire。

## 本地验证

当前执行机为 x86-64。以下结果全部通过：

```text
./scripts/test-native-architecture.sh
NATIVE ARCHITECTURE TEST PASS: native=x86-64; mismatch, unknown and missing expectations rejected

cargo test --locked --offline --workspace --all-targets --all-features
exit 0

cargo clippy --locked --offline --workspace --all-targets --all-features -- -D warnings
exit 0

cargo build --locked --offline --workspace --all-targets --all-features --profile production
Finished production profile; exit 0
```

`check-formal-docs.sh`、`check-architecture.sh`、shell syntax 与 `git diff --check` 同时通过。该本地结果只
证明 x86-64 host 和通用构建合同，不证明 ARM64 原生执行。

Graph V2 producer 已在仓库所在 `${PERSISTENT_DIR}` 持久文件系统通过；本地随后复制同一已校验 generation、仅把非权威 locator
的 producer 标签改为 ARM64，用它验证 consumer 的digest比较、正式range-open、七类查询与FullArtifact scrub路径。这个
模拟只验证门禁控制流，既不证明ARM64生成字节，也不是物理HDD性能证据；真正的架构确定性只能由远端两个原生producer
生成的独立制品互认关闭。

Generation-scrub门禁的本地round-trip、同架构拒绝、payload/cursor/control损坏、额外entry、symlink、production profile和持久路径负向合同均通过。CI已接入两个producer、两个反向consumer和receipt上传；尚无最终提交的原生ARM64执行结果，状态仍为门禁就绪而非认证通过。详细证据见[Generation scrub互换记录](GENERATION_SCRUB_NATIVE_INTERCHANGE_VERIFICATION.md)。

独立 HTTP E2E 在修正过期的 Manifest v5 测试断言为当前 v6 合同后，默认、adaptive LZ4 fast低缓存、
adaptive Zstandard level 1低缓存及portable CRC四种配置全部通过。断言修正不放宽备份、WAL不变性或
恢复检查。

## 远端状态

包含本门禁实现的提交 `5734436` 触发
[GitHub Actions run 34923296006](https://github.com/doiito/CogniviumDB/actions/runs/34923296006)。
`quality-x86-64`、`quality-arm64` 与 `audit` 均为 `runner_id=0`、`steps=[]`；三个 check annotation
一致说明近期账户付款失败或 Actions spending limit 需要提高。双向 portable consumer 因上游失败而
跳过，因此没有任何仓库 step 或新架构自证脚本在远端执行。

这是 runner 分配前的外部账户阻断，不是产品步骤失败，也不能记为任一原生架构通过。账户恢复后
必须在包含该实现的同一提交或后继提交取得五个实际成功 job，并核对日志中的两类架构证据。
ADR-0205加入后，还必须核对两个quality上传的`graph-v2-portable-*`产物及两个对端consumer的digest、scrub和查询日志；
门禁代码已落地但远端未运行期间，Graph V2与产品总体双原生状态继续保持Partial。

包含ADR-0205实现的提交`3cbc93577a6a5a8eea0af8900966f584b17ce780`触发
[GitHub Actions run 35044294917](https://github.com/doiito/CogniviumDB/actions/runs/35044294917)。该run的
`quality-x86-64`、`quality-arm64`和`audit`仍全部为`steps=[]`，检查注释逐字说明近期账户付款失败或spending limit
需要提高；portable consumer因三个上游失败而跳过。故本run没有执行Graph V2 producer、上传或consumer，也没有改变Partial结论。

只读副本写栅栏提交`517d6a32afed10947ef5d38f23b065c7e7862d57`触发
[GitHub Actions run 35048133211](https://github.com/doiito/CogniviumDB/actions/runs/35048133211)。
`quality-x86-64`、`quality-arm64`与`audit`再次全部为`steps=[]`，三个annotation仍明确为账户付款失败或spending
limit；portable consumer跳过。因此本地通过的副本合同、全工作区回归和持久ext4 E2E不能替代当前提交的原生
x86-64/ARM64认证，产品step也没有在该run中失败。

初始snapshot seed提交`73aee3f5c961a5af81805350a5ab99cc123704eb`触发
[GitHub Actions run 35049767107](https://github.com/doiito/CogniviumDB/actions/runs/35049767107)。三个上游job仍为
`steps=[]`，ARM64 annotation确认相同付款/spending limit阻断，portable consumer跳过。故ADR-0208在本地
x86-64与持久ext4的结果不能关闭双原生门禁。

目录绑定索引制品恢复提交`e71717610667eccdfe32d28a74cb97a87ded01dc`触发
[GitHub Actions run 35053520296](https://github.com/doiito/CogniviumDB/actions/runs/35053520296)。`audit`、
`quality-x86-64`和`quality-arm64`仍全部为`steps=[]`，三个check annotation均说明近期账户付款失败或spending
limit需要提高；portable consumer因此跳过。没有产品命令被执行，本地workspace、strict Clippy、production构建和
持久ext4 E2E结果不替代该提交的ARM64原生认证。

2026-09-22工具链统一提交`eb344e6`触发
[GitHub Actions run 35729268418](https://github.com/doiito/CogniviumDB/actions/runs/35729268418)。
`audit`、`quality-x86-64`、`quality-arm64`均在数秒内结束且`steps=[]`；
quality check的官方annotation明确说明近期账户付款失败或spending limit不足，
portable consumer因此跳过。该run没有执行仓库构建或测试步骤，不能记为
Rust 1.98.1双原生认证，也不是产品测试失败。

用户提供的云服务器经只读探测为`x86_64`；`lsblk`报告块设备型号
`LOGICAL VOLUME`、`ROTA=1`。旋转标志不能证明底层是可独占的物理HDD，
该机器也不能承担原生ARM64 producer/consumer。因此未在其上重复本机
已通过的x86-64测试；原生ARM64和物理HDD发布门禁继续开放。
