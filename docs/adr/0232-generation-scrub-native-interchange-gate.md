# ADR-0232：Generation V2 与渐进Scrub双原生互换门禁

- 状态：Implemented；双原生远端执行证据开放
- 日期：2026-09-17
- 关联：ADR-0175、0227、0228、0230、0231

## 1. 问题

通用backup互换可以证明数据库页、WAL和索引格式可移植，既有replication package夹具可以证明page codec与恢复ledger可移植，但两者都不包含Generation V2 Merkle sidecar、generation Manifest以及`maintenance/scrub`持久cursor。仅在单架构运行单元测试不能证明另一原生架构能够继续由本架构写出的叶游标。

## 2. 制品边界

新增独立bundle：

```text
bundle/
  generation-root/
    REPLICA-FORMAT
    REPLICA-CURRENT
    generations/...
    maintenance/scrub/SCRUB-CURSOR.json
  control.json
```

producer必须通过正式`LocalGenerationStore`构建V2 Merkle generation，以64 KiB规范叶创建至少三叶payload，再通过`LocalGenerationReader`和`GenerationScrubSession`推进到payload第一叶完成。禁止手写Manifest、sidecar或cursor。control使用严格未知字段拒绝的版本化JSON，绑定producer架构、源码revision、recipe、完整bundle树摘要、generation名称/摘要和耐久cursor revision/文件/next leaf。

树摘要按排序后的目录与常规文件计算，绑定entry类型、相对路径、文件长度和内容；symlink、特殊文件、绝对/父级路径均拒绝。control位于generation root之外，避免摘要自引用。

## 3. Consumer证明

consumer必须先证明当前kernel、Rust host和测试进程是原生x86-64或ARM64，并拒绝与producer相同的架构。读取制品后按以下顺序执行：

1. 严格解析control并验证源码revision与当前checkout一致；
2. 在任何产品open或写入前复算完整generation-root树摘要；
3. 使用正式内置算法registry完整打开CURRENT，验证Manifest、sidecar和全部payload；
4. 打开producer留下的cursor，要求revision、generation、文件与`next_leaf=1`精确匹配；
5. 第一个consumer批次必须从payload叶1继续，不允许从0重扫或跳到2；
6. 继续有界批次直到产生完整cycle receipt，再重开确认新cursor可恢复；
7. 输出create-new、sync的严格receipt，绑定输入摘要、双架构、revision、generation摘要和完成边界。

consumer允许推进下载后的私有副本，但不得修改control或把消费后的树与producer原始树混用。

## 4. CI编排与失败语义

原生quality矩阵的x86-64与ARM64 job各自产生一个bundle并上传。两个portable consumer job下载对端bundle，在目标原生runner完成架构自证后执行上述消费并保存receipt。producer、artifact上传、consumer或receipt任一失败均阻断；不得使用`continue-on-error`。

本地测试覆盖同内核模拟标签的正向逻辑、同架构拒绝、payload/cursor/control损坏、额外entry及symlink。它们证明门禁实现，不证明双原生执行。交叉编译、QEMU、手工修改架构字段、runner标签或未启动的CI job都不能关闭原生门禁。

## 5. 资源与性能

producer/consumer使用`${PERSISTENT_DIR}`或CI runner持久工作目录，脚本明确拒绝`/tmp`和`/dev/shm`。树、sidecar、payload、cursor都沿用正式父内存、容量、I/O governor和deadline；夹具尺寸保持有界，不承担物理HDD性能认证。物理HDD至少30对的full/progressive/reopen三臂测试仍是独立门禁。

## 6. 验收

- 本地round-trip及全部负向测试通过；
- 脚本路径、输出存在性、同架构和tmpfs拒绝合同通过；
- workspace all-features test、strict Clippy、production build、formal和architecture门禁通过；
- 最终提交的原生x86-64与ARM64 producer及两个反向consumer均实际执行成功；
- 两个receipt的source revision等于同一最终提交，且方向分别为x86-64→ARM64和ARM64→x86-64。

前四项软件实现完成但最后两项缺少远端原生执行时，只能声明门禁已就绪，不能声明双架构认证通过。

## 7. 实现结果

独立`generation_scrub_interchange`测试目标已经实现正式V2 Merkle producer、严格control/tree摘要、精确叶续扫consumer、完整周期与重开证明。同架构、payload、cursor、control、额外entry和symlink均失败关闭。production-profile入口由持久目录脚本包装，脚本检查实际filesystem类型并拒绝`/tmp`、`/dev/shm`、tmpfs及ramfs。

CI的两个quality job分别上传`generation-scrub-portable-{architecture}`；两个反向consumer下载对端bundle并上传保存7天的方向性receipt。没有使用模拟标签或`continue-on-error`。本地round-trip、负向测试、workspace全目标全特性测试、production profile全目标构建、gate-tool、formal、architecture及strict Clippy已经通过；原生ARM64 producer和两个真实反向receipt尚未产生，所以双原生认证仍保持开放。
