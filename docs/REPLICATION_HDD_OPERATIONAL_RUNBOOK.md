# 可恢复复制物理 HDD 运行场景手册

本手册只描述 ADR-0219 的单场景生产执行器。最终认证要求在原生 x86-64 与 ARM64 主机上分别生成 warm/cold × idle/query/checkpoint 六份报告，随后交给最终聚合器和部署 SLO 策略裁决。虚拟盘、tmpfs、容器内伪造设备名、交叉编译二进制或缺少另一架构报告都不会通过。

## 安全前置条件

- 使用 clean revision 对应的 production 构建；选择清单和六个 package 必须来自同一基础矩阵。
- `package-root`、`workspace`、报告输出父目录及前台数据库位于同一已证明物理 HDD mount；所有目录预先存在。
- 宿主机必须独占。执行期间停止无关任务、自动备份、定时维护和其他磁盘消费者。
- cold 模式会执行宿主级 page-cache 驱逐，必须使用 root、初始 mount namespace、独占锁及精确授权 token；共享机器禁止运行。
- 输出必须不存在。执行器使用 create-new 发布，不覆盖旧证据。

构建：

```bash
cargo build --profile production --features hdd-benchmark \
  --bin cognivium-replication-hdd-fixture \
  --bin cognivium-replication-hdd-operational
```

## 生成六包输入

输出根必须不存在，workspace和输出父目录必须位于同一持久mount。正式命令直接采用选择清单的逻辑bytes、current/candidate页和codec，不提供缩小认证规模的参数：

```bash
target/production/cognivium-replication-hdd-fixture packages \
  --selection /hdd/cert/selection.json \
  --workspace /hdd/cert/fixture-workspace \
  --output-root /hdd/cert/packages \
  --deadline-seconds 21600
```

成功回执列出六包的实际encoded bytes、页数、压缩页数和package摘要。生成器先由生产store逐包强校验，再用后续场景相同的严格输入装载器重开整个矩阵，最后一次性
发布输出根。命令失败时不得手工移动私有staging充当完成输入；检查原因和残留容量后，可继续使用仍不存在的输出根重试。

## 六包输入清单

`package-root`中的运行清单必须绑定选择清单摘要，并精确列出六个目录。每个目录只能含`MANIFEST.json`和`PAYLOAD.bin`。

```json
{
  "schema_version": 1,
  "gate": "replication_hdd_operational_input",
  "selection_digest": "<64-hex>",
  "cases": [
    {"variant":"current","dataset":"low_entropy","directory":"current-low"},
    {"variant":"current","dataset":"mixed","directory":"current-mixed"},
    {"variant":"current","dataset":"high_entropy","directory":"current-high"},
    {"variant":"candidate","dataset":"low_entropy","directory":"candidate-low"},
    {"variant":"candidate","dataset":"mixed","directory":"candidate-mixed"},
    {"variant":"candidate","dataset":"high_entropy","directory":"candidate-high"}
  ]
}
```

相对目录禁止`..`、绝对路径和 symlink。执行器复核 package/payload 强摘要、逻辑字节数、页边界、codec 和可压缩输入的实际压缩命中；任一漂移会在采样前终止。

## 前台输入清单

idle 场景不得传`--foreground-root`或`--foreground-manifest`。

query/checkpoint输入由同一生产工具生成。输出根必须不存在；逻辑查询payload不少于选择清单的正式package逻辑bytes且不少于应用cache预算的两倍：

```bash
target/production/cognivium-replication-hdd-fixture query \
  --selection /hdd/cert/selection.json \
  --workspace /hdd/cert/fixture-workspace \
  --output-root /hdd/cert/foreground \
  --payload-bytes 262144 \
  --row-group-cache-bytes 67108864 \
  --filter-cache-bytes 16777216 \
  --checkpoint-payload-bytes 262144 \
  --deadline-seconds 21600
```

生成器通过正常事务写入、checkpoint、关闭、只读重开、数据库强校验和三类查询oracle校验后，才原子发布`query-db`、`checkpoint-db`、两份清单和回执。
入口按v2清单中的同一缓存硬上限重建只读配置，并重新统计全部普通数据库文件；任何symlink、特殊文件、字节数漂移或物理数据库不大于应用cache都会在计时前拒绝。
清单位于`foreground-root`内，数据库目录只使用相对路径：

```json
{
  "schema_version": 2,
  "gate": "replication_hdd_foreground_input",
  "interference_mode": "foreground_query_read",
  "database_directory": "query-db",
  "tenant": "cognivium-hdd-query-fixture",
  "maximum_operations": 1000000,
  "row_group_cache_bytes": 67108864,
  "filter_cache_bytes": 16777216,
  "database_bytes": 4294967296,
  "queries": [
    {
      "cypher": "MATCH (c:Claim) WHERE c.subject = $subject RETURN c.id, c.subject LIMIT 1",
      "parameters": {"subject":"hdd-query-entity-000000002048"},
      "max_rows": 1,
      "max_scan_rows": 1000000,
      "deadline_ms": 30000,
      "consistency": "strict"
    }
  ]
}
```

checkpoint 场景使用独立既有数据库目录。每个复制 sample 会启动一个新 session，幂等键自动附加单调 session 标识：

```json
{
  "schema_version": 2,
  "gate": "replication_hdd_foreground_input",
  "interference_mode": "checkpoint_write",
  "database_directory": "checkpoint-db",
  "tenant": "cognivium-hdd-checkpoint-fixture",
  "idempotency_prefix": "hdd-checkpoint-fixture",
  "payload_bytes": 262144,
  "maximum_operations": 1000000
}
```

## 执行命令

以下 warm idle 示例中的所有路径都必须替换为目标 HDD 上的绝对路径：

```bash
target/production/cognivium-replication-hdd-operational \
  --selection /hdd/cert/selection.json \
  --package-root /hdd/cert/packages \
  --package-manifest /hdd/cert/packages/run.json \
  --workspace /hdd/cert/workspace \
  --output /hdd/cert/reports/x86-64-warm-idle_qd1.json \
  --cache-mode warm \
  --interference-mode idle-qd1 \
  --host-exclusive
```

query 或 checkpoint 另加：

```text
--foreground-root /hdd/cert/foreground \
--foreground-manifest /hdd/cert/foreground/query.json
```

cold 场景另加精确授权和独占锁：

```text
--cache-mode cold \
--cold-opt-in-token I_UNDERSTAND_GLOBAL_PAGE_CACHE_EVICTION \
--cold-lock-path /run/lock/cognivium-replication-hdd.lock
```

成功时 stdout 只输出报告路径和 BLAKE3 摘要的 JSON。任一 cache、前台、复制、校验、设备计数或原子发布错误返回非零；不得手工补写报告或把失败 workspace 当作样本。完成一个架构的六份报告后，使用规范场景文件名交给`scripts/certify-replication-production-hdd.sh`；只有两个原生架构、双向制品互换、全部场景及部署 SLO 同时通过才是生产 HDD 认证。
