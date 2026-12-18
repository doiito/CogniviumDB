# CogniviumDB

[简体中文](README.md) | [English](README.en.md) | [日本語](README.ja.md)

> **エージェントのための証拠優先ナレッジデータベース**  
> Evidence-first knowledge database for agents

**ステータス：** Production Preview（GA 未到達） · **ライセンス：** Apache-2.0 · **言語：** Rust（ツールチェーンは 1.98.1 に固定）

> **リポジトリについて**：この GitHub 公開リポジトリは開発バージョン `dd66054b` からエクスポートしたソース配布物で、データベース、サーバー、SDK、プロトコル、ビルド依存関係を含みます。完全なテストスイート、ベンチマークデータ、設計アーカイブは開発リポジトリに保持されています。本文中のリポジトリ規模とテスト数値は開発リポジトリのものです。公開リポジトリ内のドキュメント、テスト、設計アーカイブはそれぞれの履歴バージョンに対応している場合があります。

CogniviumDB は、エンティティ、原子的事実（Claim）、証拠（Evidence）、出所（Provenance）、双時間（有効時間 + システム時間）、および検索の履歴を**単一の単調増加するコミット系列**にまとめたデータベースです。エージェント、RAG プラットフォーム、企業ナレッジベースに対して、復旧可能・監査可能・再現可能な知識の読み書きを提供します。

汎用ベクトルデータベースでも、完全な OLTP/OLAP SQL データベースでもありません。重点は、**採用されたすべての事実が証拠までたどれること、すべての変更に決定的な順序と復旧経路があること、すべての検索チャネルが権威状態で再検証されること**にあります。

> 本プロジェクトは活発に開発中であり、現在は **Production Preview** です。一部の機能は完成して専用の検証を持っていますが、他は Partial または未クローズのリリースゲートを抱えています。項目ごとの状態・検証証拠・残るゲートは開発リポジトリの最新の要件追跡マトリクスと生の検証記録を基準にしてください。この公開リポジトリの[要件追跡マトリクス](docs/REQUIREMENTS_TRACEABILITY.md)は履歴スナップショットである場合があります。本プロジェクトを GA 認証済みの本番システムとして扱わないでください。

---

## なぜ CogniviumDB か

- **結論より証拠を優先**：事実は位置特定可能な Evidence に支えられる必要があります。ベクトル類似度やテキストヒットは候補の想起のみを担当し、直接「事実」にはなりません。
- **単一のコミット系列**：知識、リソース、Agent Memory、監査、Outbox/CDC、実行レシートが単一の単調増加 `commit_seq` を共有し、スナップショット、復旧、増分消費を可能にします。
- **双時間とスナップショット**：有効時間とシステム記録時間を区別し、現在ビュー、履歴ビュー、固定コミットスナップショットの読み取りをサポートします。
- **復旧と検証**：セグメント WAL、チェックポイント、列指向 MVCC ストレージ、バックアップ検証、リカバリパック、読み取り専用レプリカのシード。永続インデックスは再構築可能な派生物であり、既定で正確/権威フォールバック経路を保持します。
- **検索の統一ガバナンス**：全文、ベクトル、学習スパース、Claim グラフ、グラフ分析、スカラー、時間クエリに加え、RRF 融合、GraphRAG、回答検証がテナント、認可、スナップショット、リソース境界を共有します。
- **保守的で明示的な既定値**：高度な永続インデックス、ページ/リカバリパックの圧縮コーデック、オフライン疎モデルは明示的な設定または有効化が必要です。正確性とメディアのゲートを通過していない機能は既定経路になりません。

---

## 主な機能

### 証拠優先の知識モデル

- **Observation → Evidence → Claim**：外部観測はレビュー/昇格を経て Claim になります。置換、取消、一括状態遷移、構造化された矛盾関係（Contradiction / support・refute Evidence）、解決記録をサポートします。
- **Verified current view**：現在ビューは状態、システムスナップショット、有効時間を同時に検証します。位置特定可能な証拠がない、または制約を満たさない観測は検証済みビューに入りません。
- **構造化された矛盾と終端状態**：永続的な Contradiction 関係、複数のオープン関係の保護、TTL と終端状態のクリーンアップ、Artifact に紐づく Evidence の正確なバージョン検証。
- **EvidenceBundle と回答検証**：`verify-answer` が証拠欠落、衝突、劣化を構造化して返します。
- **ExternalProvenanceRef / ExecutionReceipt**：不透明な外部出所参照、ダイジェスト/時刻/スナップショット束縛、実行レシート。
- **Agent Memory**：Working / Episodic / Procedural / Reflective メモリ、TTL、イベント時間、出所、バージョン/tombstone、フィードバック、レビュー、統合（consolidation）。
- **セマンティック層**：テナント Context のコンパイル、Shape/Ontology、ProjectionSet、JSON-LD / N-Quads エクスポート（標準の完全網羅は Partial）。
- **リソースとライフサイクル**：永続的な Resource / Entity / Artifact / Chunk、楽観的バージョン、tombstone、履歴スナップショット、保持期限（Retention）、削除インテント、リーガルホールド（ライフサイクルは Partial）。

### 永続化、復旧、レプリケーション

- **先行書き込みログ（WAL）**：magic/version/length/CRC/コミットマーカーを持つセグメント WAL v2/v3 と連続コミット番号。チェックサムが正しくコミットマーカーのある完全なフレームだけが可視になり、ログ中央の破損は起動失敗になります。
- **列指向 MVCC ストレージ**：Columnar v3 multi-Base、Delta Run、Manifest による複数 Base の範囲ディレクトリ、MVCC スナップショット、ストリーミング compaction、範囲ローカルチェックポイント、段階的/二段階の領域回収。
- **チェックポイント、バックアップ、検証**：`verify`、`checkpoint`、`backup`、`verify-backup`、チェックポイント・リカバリパック、WAL 保持。バックアップは CI の相互運用ゲートの下で x86-64 と ARM64 を跨いで交換可能です。
- **一貫性復旧とレプリカ**：`replica-seed` が一貫したバックアップから読み取り専用レプリカ世代を作成します。再開可能なレプリケーションミラー、オフラインレプリカ管理/修復ツール、Merkle 版付き完全性ツリー、増分スクラブを提供（物理メディアと二重アーキテクチャのゲート通過まで既定は V1）。
- **暗号化と Retention（Partial）**：AWS KMS エンベロープ暗号化を用いた `serve-encrypted` / 静的マルチデータベースインスタンス、暗号化インデックス世代、鍵ローテーション、Retention 成果物を提供。完全な暗号化レプリケーション、Retention の全ライフサイクル、外部バックアップ証明は未完了です。
- **トランザクショナル Outbox / CDC**：業務トランザクションと `commit_seq` を共有し、tenant + consumer の永続カーソル、冪等 ack、lag メトリクスを提供します。

### 複数経路の検索、グラフ、分析

- **全文検索**：インメモリの eager BM25 とページド BM25（ページディレクトリ、二重 CRC、Raw/LZ4/Zstandard の選択可能なコーデック、外部ビルド、増分追従）。
- **ベクトル検索**：正確なベクトルスキャンを正しさの oracle とし、ページド正確層、ANN/グラフインデックス、RaBitQ、PQ/OPQ 量子化、リランキング経路を明示的に有効化可能。
- **学習スパース検索**：provider-neutral な producer SPI、オフライン SPLADE モデルアダプタ、ページド成果物。モデルとランタイムの明示的設定が必要です（既定は無効）。
- **Claim グラフと GraphRAG**：永続 CSR/CSC Claim グラフ、フィルタ付き走査、証拠に裏付けられた GraphRAG 結果とフォールバック経路。
- **グラフ分析**：PageRank/PPR、WCC、Louvain/Leiden、中心性、類似度。永続ページド世代と有界な分析ジョブに対応。
- **スカラー、範囲、時間統計**：正確な十進/数値範囲、プレフィックス範囲、有効時間順の集計、時点別の正確件数。
- **融合と検証**：RRF 融合、候補予算と期限、認可とスナップショットの再確認、権威状態の再検証、`verify-answer`。

> 高度なインデックスの多くは既定経路を自動では置き換えません。明示的な build / activate によって世代を公開し、正確性・リソース・メディアのゲートを満たした後にのみ有効になります。

### リソースガバナンス、セキュリティ、監査

- **メモリと I/O のガバナンス**：プロセスレベルの retained-memory 親プールと子プール（memtable、WAL 復旧、codec セッション、キャッシュ、インデックス Provider、クエリ wire バッファなど）、およびデバイス単位で共有される I/O governor、期限スケジューリング、有界キュー、バックプレッシャー。
- **認証と認可**：Bearer トークン、スコープとポリシー世代、ロール/明示的 allow/deny、ケイパビリティ、purpose / workspace / resource-domain 制約、フィールド/オブジェクト単位のポリシー。ポリシー更新は不変スナップショットで行われ、失敗時はフェイルクローズします。
- **外部 ID とトランスポート保護**：有界なリモート OIDC Discovery/JWKS、短命署名ケイパビリティトークンと二者承認（scoped）、インバウンド TLS 1.3 / mandatory mTLS + SPIFFE ワークロード ID、CRL と共同ローテーション。クライアント SDK と MCP は共通の mTLS 設定をサポートします。
- **可観測性と監査**：構造化トレース、低基数メトリクス、`/metrics`、クエリアド、Outbox/CDC、失敗/性能の証拠記録。ログはトークン、原文、ベクトルを記録しません。
- **厳格なエンジニアリング規則**：`unsafe_code = "forbid"`、1 ファイル最大 3,000 行、ポート&アダプタ境界、Engine を唯一の構成ルートとすること。ストレージ形式、API、認可、時間意味論の変更には ADR と復旧テストが必要です。

### インターフェース、SDK、デプロイ

- **組み込み**：Rust クレート `cogniviumdb` と C ABI（C11/C++17 ヘッダ、shared/static、サニタイザゲート）。
- **サーバー**：単一バイナリ `cogniviumd` が HTTP/JSON v1（[`docs/openapi.yaml`](docs/openapi.yaml)）、`/health/live` と `/health/ready`、gRPC `QueryService.StreamPages`（[`proto/cognivium/query/v1/query.proto`](proto/cognivium/query/v1/query.proto)）を提供します。
- **エージェントツール**：`cognivium-mcp` は stdio 経由で制限付きの MCP ツールとリソースを提供します。既定ツールはすべて読み取り専用で、書き込みツールと管理ツールは明示的な allowlist 有効化が必要です。書き込み操作は契約に従い呼び出し側が生成した冪等キーを伴います。
- **クライアント SDK**：Rust、Go 1.22+、Java 8、Python 3.10+（sync/async）、Node.js 20+ TypeScript。共通で `X-Cognivium-Protocol-Version: 1` を送信/検証し、既定で HTTPS を要求、リダイレクトと自動リトライを禁止し、リクエスト/レスポンス/期限の上限を設け、認証情報を秘匿します。
- **デプロイ**：単一バイナリ、非 root コンテナイメージ（[`Dockerfile`](Dockerfile)）、[`compose.yaml`](compose.yaml)、systemd ユニット（[`deploy/cogniviumdb.service`](deploy/cogniviumdb.service)）。本番では TLS/mTLS、権限制限された秘密ファイル、専用データディレクトリを使用してください。

---

## アーキテクチャと中核不変条件

CogniviumDB は**ポート&アダプタ**アーキテクチャを採用しています。トランザクション、知識意味論、クエリ処理、セキュリティポリシーは安定したコアにあり、ディスク配置、インデックスアルゴリズム、プロトコル、バックグラウンド実行器は狭いインターフェース経由で注入されます。`engine` が唯一の構成ルートです。詳細は [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) と [`docs/DESIGN.md`](docs/DESIGN.md) を参照してください。

中核不変条件：

1. クライアントが厳格な成功応答を受け取る前に、完全なトランザクションフレームは安定メディアへ書き込み・同期済みである。
2. WAL ではチェックサムが正しくコミットマーカーのある完全なフレームのみ可視。末尾の半端なフレームは安全に無視され、中央の破損は起動を失敗させる。
3. `commit_seq` は単調増加し、主データ、Outbox、監査イベントが同じ系列を共有する。
4. テナントは認証コンテキストから取得し、リクエスト本文からは取得しない。他テナントのオブジェクトは候補集合に入らない。
5. Verified current view は状態、システムスナップショット、有効時間の制約を同時に満たす。
6. 返されるすべての事実は少なくとも 1 つの位置特定可能な Evidence に紐づく。ベクトル類似度とテキストヒットは想起のみを担当する。
7. インデックスは WAL 状態の派生物であり、破棄して最初から再構築できる。
8. tombstone、TTL、consumer cursor は派生物の即時回収に頼らず、権威状態で再検証される。

---

## 現在の状態（重要）

**現在の段階：Production Preview。GA ではなく、すぐに本番認証済みとして使えるリリースでもありません。**

下表は領域ごとの概要です。項目ごとの状態、証拠、残るゲートは開発リポジトリの最新の要件追跡マトリクスを基準にしてください。この公開リポジトリの [`docs/REQUIREMENTS_TRACEABILITY.md`](docs/REQUIREMENTS_TRACEABILITY.md) は履歴スナップショットである場合があります。

| 領域 | 状態 | 説明 |
|---|---|---|
| Claim / Evidence / Observation 台帳 | **Complete** | 永続トランザクション、状態遷移、証拠読み戻し、復旧テスト |
| 双時間の現在/履歴読み取り | **Complete** | 有効時間区間と固定スナップショット意味論 |
| EvidenceBundle / 回答検証 | **Complete** | 厳格な証拠リンク、衝突/欠落/劣化、`verify-answer` |
| CDC / Transactional Outbox | **Complete** | 業務トランザクションと共コミット、永続カーソル、冪等 ack |
| ストレージエンジン（WAL/列指向/MVCC/compaction/バックアップ） | **Partial** | ソフトウェア機能と検証は広範だが、物理 HDD、実電力断/ENOSPC、全経路メモリ、長期安定性のゲートは未クローズ |
| インデックスと検索（全文/ベクトル/グラフ/分析/スカラー/時間） | **Partial** | 永続世代、ページド/外部ビルド、フォールバックを実装。既定は正確/権威経路を維持し、高度なインデックスは明示的有効化 |
| セキュリティとガバナンス | **Partial** | 認証/認可、TLS 1.3/mTLS/SPIFFE、OIDC、署名トークン、ポリシー、監査を段階的に実装。一部入口と必須消費の接続が進行中で、独立セキュリティ監査は未完了 |
| 暗号化 / Retention / レプリケーション | **Partial** | AWS KMS 暗号化 daemon、Retention ライフサイクルとバックアップ/復元、読み取り専用レプリカ、再開可能ミラー、スクラブ/修復ツールあり。完全な暗号化レプリケーション/Retention ライフサイクルと自動フェイルオーバーは未完了 |
| Agent Memory とセマンティック層 | **Partial** | 永続 Memory、TTL、フィードバック/統合、JSON-LD エクスポートあり。完全な typed 応答、標準全網羅、長期検証は未完了 |
| SDK / C ABI / MCP / gRPC | **Partial** | 5 言語 SDK、C ABI、MCP stdio、gRPC ストリーミングクエリを実装し階層ゲートあり。完全な typed 対応と長期互換マトリクスは拡張中 |
| 分散システムと HA | **未提供** | 分散シャーディング、合意形成、自動フェイルオーバー、マルチライタークラスタはなし |

### 検証と規模のスナップショット（2026-12-18）

- 開発リポジトリの最新の記録済みテスト基準（コミット `2e81aba6`）：デフォルト workspace **6,962 通過 / 183 無視**、全 feature **7,283 通過 / 198 無視**、いずれも失敗なし。テスト記録は本番認証ではありません。
- 開発リポジトリの規模：workspace メンバー **96**（95 の crates ディレクトリ + ルートパッケージ）、`src/` と `crates/` 配下に **3,259 の `.rs` ファイル、約 102 万行の Rust**、`docs/adr/` に **1,058 件の ADR**、`docs/` に **1,565 件の Markdown ドキュメント**（いずれも当日の静的集計。この公開リポジトリは部分エクスポートです）。
- CI ワークフローは x86-64 とネイティブ ARM64 の quality ジョブ、およびバックアップ/グラフ/スクラブ成果物のクロスアーキテクチャ相互運用チェックを定義しています。ただし、領域ごとのネイティブ ARM64 実行・性能・メディア認証は要件マトリクスで項目別に追跡されています。

### 主な未クローズゲート

- **物理 HDD** でのコールド/ウォーム読み取り、書き込み、保守、混合負荷の 30 ペア認証（現在の多くの計測は永続仮想ディスクや共有ホスト由来で、外挿できません）。
- 全コンポーネントの**ネイティブ ARM64** 実行、性能、クロスアーキテクチャ相互運用、障害証拠。
- **24 時間 / 7 日 / 30 日ソーク**、実電力断、デバイス書き戻し失敗/ENOSPC、ハードウェア障害マトリクス。
- 完全な Engine State と残るメモリ owner の親予算への統合、制御された cgroup/RSS の過メモリ証明。
- 完全な typed columnar projection、JSON-LD/RDF 標準の全網羅、全入口でのオブジェクトポリシー必須消費。
- 暗号化レプリケーションの完全な inventory/retention/ack/reclaim、Retention 全ライフサイクル、外部バックアップ証明、KMS 運用境界。
- 独立セキュリティ監査/ペネトレーションテスト、サプライチェーン SBOM/署名、リリース認証、外部不変監査/WORM。

### 既知の境界と非目標

- 汎用 SQL、Cypher、GQL 互換は提供しません。クエリ言語はプロジェクト独自の Query Language です。
- 現在、分散シャーディング、合意形成、自動フェイルオーバー、マルチノード多書き込みはありません（静的単一プロセスマルチ DB は最大 32 のプライベートカタログをサポートし、各 DB に独立したリスナー/設定を持ちます）。
- メモリガバナンスは多くの重要 owner をカバーしますが、**プロセス全体の RSS のハード上限ではありません**。一部の一時コレクション、socket/TLS バッファ、クライアントバッファは親プール外に残る可能性があります。
- 保守的な既定値：Raw ページコーデック、正確なベクトル oracle、ポイントフィルタは既定オフ、高度な永続インデックスは明示的 build/activate が必要、オフライン学習スパースモデルは既定オフ。
- 物理メディア、実モデル品質/テールレイテンシ、性能 SLA、長期安定性は独立した検証が必要です。[`docs/PERFORMANCE.md`](docs/PERFORMANCE.md) と `performance-reports/` を参照してください。

---

## クイックスタート

必要条件：Linux、Rust ツールチェーン **1.98.1**（`rust-toolchain.toml` で固定、CI では `./scripts/check-rust-toolchain.sh` が検証）。永続テストと本番データには `/tmp` ではなく専用の永続ボリュームを使用してください。

### 1. ビルドとローカル起動

```bash
cargo build --release

# ローカル評価専用：本番では TLS/mTLS、権限制限された秘密ファイル、専用システムユーザーを使用
COGNIVIUM_API_KEYS='demo-key=tenant-a' \
  cargo run --release --bin cogniviumd -- serve --data-dir ./data --listen 127.0.0.1:8080
```

ヘルスチェック：

```bash
curl http://127.0.0.1:8080/health/live
curl http://127.0.0.1:8080/health/ready
```

本番の最小権限構成では、`0400` または `0600` の非シンボリックリンクなプライベートファイルを推奨します。

```bash
cogniviumd serve \
  --data-dir /srv/cognivium/data \
  --api-keys-file /run/secrets/cognivium-api-keys \
  --api-keys-reload-interval-ms 1000
```

### 2. 観測の書き込みと検索

```bash
curl -X POST http://127.0.0.1:8080/v1/knowledge/external-observations \
  -H 'content-type: application/json' -H 'authorization: Bearer demo-key' \
  -H 'idempotency-key: example-001' \
  -d '{
    "subject":"entity:server-1",
    "predicate":"status",
    "object":{"type":"string","value":"degraded"},
    "valid_from":0,
    "valid_to":null,
    "confidence":0.98,
    "evidence":{"artifact_uri":"urn:log:incident-42","content_hash":"sha256:abc","locator":"line:17","trust":0.95},
    "embedding":[0.8,0.2,0.1],
    "text":"server-1 degraded because disk pressure"
  }'

curl -X POST http://127.0.0.1:8080/v1/retrieval/graph-rag \
  -H 'content-type: application/json' -H 'authorization: Bearer demo-key' \
  -d '{"query":"disk pressure","query_vector":[0.8,0.2,0.1],"max_hops":2,"max_candidates":50,"max_evidence":20}'
```

### 3. 検証、チェックポイント、バックアップ

```bash
cargo run --release --bin cogniviumd -- verify --data-dir ./data
cargo run --release --bin cogniviumd -- checkpoint --data-dir ./data
cargo run --release --bin cogniviumd -- backup --data-dir ./data --output ./backups/snapshot-1
cargo run --release --bin cogniviumd -- verify-backup --directory ./backups/snapshot-1
```

`verify-backup` はデータベースを開かず、マニフェストとファイルを読み取り専用で確認します。復元訓練では新しい復元ディレクトリで通常の `verify` と業務チェックを実行してください。完全なコマンドと設定は [`docs/OPERATIONS.md`](docs/OPERATIONS.md) を参照してください。

### 4. MCP（stdio）の使用

```bash
cargo build --release --locked --bin cognivium-mcp
export COGNIVIUM_API_TOKEN='replace-with-a-scoped-token'

./target/release/cognivium-mcp \
  --base-url http://127.0.0.1:8080 \
  --allow-insecure-loopback
```

既定ツールはすべて読み取り専用です。書き込みツール、ガバナンス/Retention 管理ツールは `--tools` による明示的な allowlist 有効化が必要です。書き込み操作は契約に従い呼び出し側が生成した安定した `idempotency_key` を伴います（一部の読み取り専用管理ツールは冪等キーを受け付けません）。本番では HTTPS と明示的な CA/mTLS マテリアルを使用し、`--allow-insecure-loopback` を渡さないでください。詳細は [`docs/MCP_SERVER.md`](docs/MCP_SERVER.md) を参照してください。

### 5. コンテナ評価

```bash
# ローカルコンテナ評価（compose.yaml を参照）
COGNIVIUM_API_KEYS='demo-key=tenant-a' docker compose up --build
```

公開リポジトリは単一バイナリ、非 root コンテナイメージ（[`Dockerfile`](Dockerfile)）、[`compose.yaml`](compose.yaml) をローカル評価用に提供します。本番環境では引き続き [`docs/OPERATIONS.md`](docs/OPERATIONS.md) に従い TLS/mTLS、鍵ファイル、専用データディレクトリを設定してください。

---

## ドキュメントマップ

| ドキュメント | 内容 |
|---|---|
| [`docs/REQUIREMENTS_TRACEABILITY.md`](docs/REQUIREMENTS_TRACEABILITY.md) | この公開リポジトリ内の履歴要件追跡スナップショット。項目ごとの完了レベル、未クローズゲート、検証記録（最新状態は開発リポジトリ） |
| [`CHANGELOG.md`](CHANGELOG.md) | 元の README から移した履歴状態・検証・リリース追跡記録 |
| [`docs/ASSESSMENT.md`](docs/ASSESSMENT.md) | この公開リポジトリ内の Preview 受け入れ境界と未完了項目の履歴評価スナップショット |
| [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) / [`docs/DESIGN.md`](docs/DESIGN.md) | アーキテクチャ、不変条件、コンポーネント境界、ポート&アダプタ規則 |
| [`docs/OPERATIONS.md`](docs/OPERATIONS.md) | 起動/停止、鍵/証明書/ポリシーファイル、復旧、レプリケーション、運用上限 |
| [`docs/TESTING.md`](docs/TESTING.md) | テスト階層、ゲートコマンド、クロスアーキテクチャ、性能/障害検証規則 |
| [`docs/MCP_SERVER.md`](docs/MCP_SERVER.md) | MCP ツール、リソース、TLS/mTLS、プライベート承認 |
| [`sdk/README.md`](sdk/README.md) | 5 言語 SDK ガイド、TLS フィールド、プロトコル契約 |
| [`docs/openapi.yaml`](docs/openapi.yaml) | HTTP/JSON v1 OpenAPI 記述 |
| [`proto/cognivium/query/v1/query.proto`](proto/cognivium/query/v1/query.proto) | gRPC ストリーミングクエリ契約 |
| [`docs/adr/`](docs/adr/) | アーキテクチャ決定記録と設計根拠（開発リポジトリに 1,058 件、公開リポジトリは一部を保持） |

開発リポジトリには `docs/SQL_AND_ORDINARY_OPERATIONS.md`、`docs/PRODUCTION_COMPLETION_PLAN.md`、`proposal/` も含まれますが、公開ソースエクスポートには含まれません。

---

## ロードマップ（方向性であり約束ではありません）

以下の方向性は現在のリポジトリ状態、および開発リポジトリの要件追跡マトリクスと `proposal/` の設計文書に基づいています。優先度と時期は変更される可能性があります。**設計文書やブランチの存在は、機能が納品済みであることを意味しません。**

### 短期：Production Preview → GA のハードゲートを閉じる

- **物理 HDD** のコールド/ウォーム読み取り、書き込み、保守、混合負荷の 30 ペア認証を完了し、ゲート通過までは Raw/正確/互換の既定値を維持する。
- 各コンポーネントの**ネイティブ ARM64** 実行、性能、クロスアーキテクチャ相互運用、障害証拠を完了する。
- **24h / 7d / 30d ソーク**、実電力断/ENOSPC/ハードウェア障害マトリクス、独立セキュリティ監査を完了する。
- **暗号化レプリケーションと Retention の全ライフサイクル**（完全な retained inventory、retention/ack/reclaim、外部バックアップ証明、KMS 運用境界）を収束させる。
- Engine State と残る owner を共通の親メモリ予算に統合し、完全な typed columnar projection と JSON-LD/RDF 標準全網羅を進める。
- 開発ブランチではコールドリード、初回時間バケット、正確フォールバック、SQL/分析プッシュダウン、混合負荷のテールレイテンシ最適化を継続する（関連実装と専用記録は開発リポジトリにあり、今回の公開ソースエクスポートには含まれない。エンドツーエンドの普遍的高速化は約束しない）。

### 中期：検索とグラフ分析の効率

- 大規模ナレッジグラフ向けの階層的ハイブリッドインデックスと統計高速化（`proposal/` の **KG-PathBWT**：パスインデックス、統計の物化、動的更新、クエリルーティング）をプロトタイプとゲート検証で評価する。
- マルチベクトルフィールド、マルチモーダル拡張、グラフ–ベクトル融合ストレージなどの提案方向を探索する。候補最適化は、正確性 oracle、リソース保存則、物理メディア、二重アーキテクチャのゲートを通過してから既定経路に昇格する。
- 開発ブランチでは通常 DB の分析機能、名前付きグラフ、ネイティブ API/セッション、制御された読み取り専用 SQL などの方向を継続的に改善する（今回の公開ソースエクスポートには含まれない）。

### 長期：エコシステムとマルチノード機能

- 分散シャーディング、合意形成、自動フェイルオーバー、オンライン多書き込みレプリケーションは現在**未納品**であり、別途の設計と認証が必要です。現在のレプリケーションとレプリカ管理は明示的な運用者管理ワークフローです。
- SDK の完全な typed API/管理 API 対応、バージョン間互換マトリクス、パッケージ署名/SBOM、サプライチェーン検証を拡充する。
- サンプル、デプロイテンプレート、多言語ドキュメント、コミュニティ統合を増やす。実運用のフィードバックと検証データを歓迎します。

---

## コントリビューションとサポート

CogniviumDB はまだプレビュー段階であり、実際の試用フィードバック、クロスプラットフォーム検証、質の高い貢献が重要です。

- **試用と問題報告**：コミット、OS/アーキテクチャ、コマンドと設定、期待結果と実際の結果、最小再現を含む再現可能な issue を提出してください。実際の秘密情報や顧客データを含めないでください。
- **コードやドキュメントへの貢献**：まず [`CONTRIBUTING.md`](CONTRIBUTING.md) と [`AGENTS.md`](AGENTS.md) を読んでください。ストレージ形式、API、認可、時間意味論の変更には ADR、互換性説明、復旧テストが必要です。提出前に関連ゲートと `./scripts/verify.sh` を実行してください。
- **性能変更**：正しさの差分、データ規模、レイテンシ分位点、ハードウェア/メディア情報を提示してください。共有ホストや仮想ディスクの結果を物理 HDD/ネイティブ ARM64 の結論として扱わないでください。
- **Partial 項目の解消**：[`docs/REQUIREMENTS_TRACEABILITY.md`](docs/REQUIREMENTS_TRACEABILITY.md) から未クローズゲートや Partial 項目を選んでください。物理 HDD、ARM64、長期ソーク、SDK サンプル、翻訳、ドキュメントの貢献も歓迎します。
- **セキュリティ開示**：公開 issue で脆弱性を開示しないでください。[`SECURITY.md`](SECURITY.md) に従い、GitHub Security Advisories の非公開窓口から再現手順、影響バージョン、修正案を報告してください。
- **プロジェクト支援**：エージェント/RAG や監査可能なナレッジベースの用途に役立つ場合、スター、同僚への共有、実ハードウェアでの検証、issue や設計議論を通じた Preview ゲートの解消への協力をお願いします。

---

## ライセンス

[Apache License 2.0](LICENSE) の下で提供されています。
