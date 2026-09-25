# 索引制品暂存恢复验证记录

日期：2026-09-25
状态：软件协议已实现；物理断电与双原生认证开放

## 实现边界

- buffered、streaming、External和通用workspace共用`staging/build-<UUIDv7>/`所有权与安装协议；正式
  `generations/`不再承载新私有临时目录。
- writable open先有界收集并验证全部候选，再删除任何候选。非规范名称、未知成员、符号链接、子目录、
  特殊文件、过多成员或字节超限使整个协调零删除失败关闭；read-only open只验证可选目录类型，零写。
- 发布先同步每个文件和Manifest，再同步候选目录，以no-replace rename安装，最后同步`generations/`和
  `staging/`。rename后的不确定结果移入quarantine并同步三个相关目录；同generation永不覆盖。
- `staging/`内的严格空目录版本标记只触发一次旧`.tmp-<UUIDv7>`布局迁移，避免每次打开扫描全部正式
  generation；该空目录不进入文件制品或备份清单。
- `index-testkit`只在dev依赖图中装饰真实source、builder、workspace和byte source；生产配置中没有故障开关。

## 自动化证据

```text
cargo test --locked --offline -p cognivium-index-testkit --all-targets
cargo test --locked --offline -p cognivium-index-artifact-local --all-targets
cargo test --locked --offline -p cognivium-index-sparse-paged --all-targets --all-features
```

Store层对scratch write/open/remove、final file sync、candidate directory sync、no-replace rename、generation
directory sync和staging directory sync共8个阶段分别执行Error、panic和独立子进程exit。进程退出后的writable
reopen必须完成协调；结果只允许无新代或完整可打开的新代，随后同代或下一代健康发布成功。

真实learned-sparse Provider使用96个逆序document、每个12个非零项、64 KiB run/window和fan-in 2，先硬断言
产生多个spill run和多个merge pass，再执行：

- 20个Error case：source首项/中途、scratch首次/后续写、短写、短读、损坏、open/remove，四个final的逐次
  write/open，以及final read短读/损坏；
- 8个panic case：source、scratch write/read/open/remove和final write/open/read；
- 16个独立进程exit case：source首项/中途、scratch两次写/read/open/remove、final read，以及四个final的
  逐次write/open。

每项都验证失败generation不可见、旧generation查询摘要不变、私有staging为空或重开后被协调、同一设备
容量reservation为零，并在相同根执行健康重试。测试根位于仓库所在持久文件系统，不把`/tmp`/tmpfs结果
用作证据。

## 未覆盖边界

独立进程exit证明未运行Rust析构时的命名空间恢复，但不模拟磁盘控制器丢写、文件系统断电窗口或设备返回
真实ENOSPC/EIO。物理HDD cold/warm与前台查询干扰、原生x86-64/ARM64互产互读、真实模型全生命周期和
长稳仍是独立硬门禁；本记录不得用于关闭这些项目。
