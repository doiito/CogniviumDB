# Vector Point Route格式基础验证

日期：2026-09-27
状态：Node codec complete；完整point-route未完成

## 已实现

- 独立`point_route`模块及`PointRouteKey`、`PointLocator`、叶record与内部child类型；
- tenant原始UTF-8字节、随后Resource ID原始UTF-8字节的规范比较，不使用摘要决定顺序；
- tenant/ID独立前缀压缩、每16条restart及严格entry-boundary验证；
- 叶节点精确key→locator语义与内部节点闭区间child路由；
- 固定little-endian node header、首末完整key与摘要、header CRC、payload CRC和完整node CRC；
- node 16 KiB～4 MiB、字符串、entry、level、reserved、排序、范围和checked locator边界门禁；
- decoder在字符串分配前验证重建长度上限。

固定单条fixture的node BLAKE3为：

```text
2fb2a30dd70fd62583bf70d729fde39311a23ca4361eaa4e6e301678dc5dd263
```

## 验证

```text
cargo test -p cognivium-index-vector-paged point_route --all-features --no-fail-fast
cargo clippy -p cognivium-index-vector-paged --all-targets --all-features -- -D warnings
cargo check -p cognivium-index-vector-paged --target aarch64-unknown-linux-gnu --features blake3/pure
```

5项定向测试通过，覆盖40条跨restart叶、跨tenant内部范围、精确/缺失路由、重复键、node限制、
locator文件边界、固定golden，以及对完整node每一个byte分别翻转后的拒绝。strict Clippy和ARM64
纯Rust交叉检查通过；后者不替代原生ARM64运行与双向工件互换。

## 开放项

本记录不能证明完整point-route。文件header与节点区摘要、空文件规范、受限后序流式writer、多层
树、ArtifactByteSource批量reader、candidate/I/O/deadline少1、同node共享、顺序scrub、FP32反向
交叉证明、External构建、发布恢复、format 1.3集成和持久介质性能仍未实现。默认writer/query路径
没有改变。
