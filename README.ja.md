# CogniviumDB · 知维データベース

<div align="center">

**エージェントのための証拠優先ナレッジデータベース**\
**Verifiable Memory and Evolving Knowledge for Agents**

[![Star on GitHub](https://img.shields.io/github/stars/doiito/CogniviumDB?style=flat)](https://github.com/doiito/CogniviumDB)
[![Rust](https://img.shields.io/badge/Rust-1.98.1-orange.svg)](https://www.rust-lang.org/)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
![Status](https://img.shields.io/badge/status-Production%20Preview-yellow.svg)
![API](https://img.shields.io/badge/API-HTTP%2FJSON%20%2B%20gRPC-green.svg)
![MCP](https://img.shields.io/badge/MCP-stdio-purple.svg)

[**English**](README.md) · [**简体中文**](README.zh-CN.md) · [**日本語**](README.ja.md) · [**変更履歴**](CHANGELOG.md)

![CogniviumDB 知维データベース。時系列の知識と証拠をつなぐグラフ](assets/CogniviumDB.png)

</div>

---

## 🌟 CogniviumDB とは？

**CogniviumDB（知维データベース）** は、ランタイム中立・エージェントフレームワーク中立の**汎用 Agent Knowledge Database（AKDB）**です。

エンティティ、原子的事実（Claim）、証拠（Evidence）、出所（Provenance）、双時間（有効時間 + システム時間）、Agent Memory、検索履歴を**単一の単調増加するコミット系列**にまとめ、エージェント、RAG プラットフォーム、企業ナレッジベースに対して、復旧可能・監査可能・再現可能な知識の読み書きを提供します。

> **「エージェントに単なるベクトルストアを渡すのではなく、検証可能・追跡可能・進化可能な長期記憶と知識基盤を渡す。」**

### なぜ必要なのか？

今日のエージェントは、一度きりの検索結果に困っているのではありません。長期運用の中で信頼し続けられる記憶に欠けています。

運用エージェントが昨日のログからサーバーのディスク逼迫を判断し、今日のメトリクスで回復を確認した。研究エージェントが先週ある論文の結論を採用し、今週それを否定する実験を見つけた。すべてがベクトルチャンク、グラフ辺、チャット履歴に還元されてしまうと、次の問いに答えられません。

- この結論は**どこから来たのか**。どの原文、バイト範囲、ページ、タイムコードが支えているのか？
- それは**いつ真だったのか**、システムは**いつ**記録したのか？
- 新しい証拠が古い結論と衝突したとき、どれが置換され、どれが取り消され、どれが検証待ちなのか？
- モデル更新、出所更新、ルール変更の後、どの知識を再計算すべきか？
- グラフ、全文、ベクトル、時間、権限の制約を**同じスナップショット**で联合に問い合わせられるか？

CogniviumDB の答えは、**知識を証拠に裏付けられた Claim としてモデル化し、変化を復旧可能なコミット系列として記録し、すべての検索経路を権威状態で再検証する**ことです。エージェントの代わりに考えるのではなく、記憶を証拠までたどれる形にし、時間の順序を与え、復旧可能にし、新しい証拠に応じて進化できるようにします。

---

## 🧭 名前の由来：CogniviumDB と「知维」

| 名前 | 意味 |
|---|---|
| **Cogni** | **Cognition / Context** を想起させる。エージェントが世界を認識し判断を形成する起点 |
| **vium** | 知識が**時間・バージョン・モデル・エージェントをまたいで進化し続ける**ことを表す。一度書かれたら静止する記録ではない |
| **知维** | 知識は平坦な 1 行ではなく、**意味・時間・証拠・表現**という複数の次元で定義される。「知维」は知識の次元を意味する |
| **データベース** | プロンプトテンプレートでも一時キャッシュでもなく、トランザクション、復旧、バックアップ、権限、監査、長期的進化を備えたデータベース |

**ブランドスローガン：**

> **CogniviumDB — Verifiable Memory and Evolving Knowledge for Agents.**\
> **为 Agent 提供可验证记忆与可演化知识。**

汎用ベクトルデータベースでも、完全な OLTP/OLAP SQL データベースでもありません。新しい製品カテゴリ **Agent Knowledge Database（AKDB）** を定義し、それに集中します。

### 隣接システムとの違い

| カテゴリ | 通常解決する課題 | CogniviumDB の違い |
|---|---|---|
| ベクトルデータベース | 意味的類似度の想起 | ベクトルは内容の派生的表現であり真実ではない。結果は Claim と Evidence で再検証する |
| グラフデータベース | 関係、走査、パターンマッチ | 関係の上に証拠、双時間、Agent Memory、複合検索、知識進化を加える |
| RDF / トリプルストア | オープンな意味論とオントロジー | 規範的意味論層と型付き高性能プロジェクションの二層モデルで互換性と実行効率を両立 |
| 全文検索エンジン | 語項、フレーズ、ランキング | 全文候補がグラフ、ベクトル、時間、権限と同じクエリ予算とスナップショットを共有 |
| Agent Memory 製品 | 会話と長期記憶 | トランザクション、出所、衝突、バージョン、クエリインターフェース、DB 運用を提供 |
| Agent / Agent OS | タスク、モデル、プロンプト、スキル、ツール、ワークフロー実行 | CogniviumDB は知識・記憶・証拠・検索のみを担当し、編成ランタイムを内蔵しない。`cognivium-mcp` は任意のアダプタ |

---

## 🎯 ポジショニングと設計目標

**ポジショニング：** エージェント向けの汎用ナレッジデータベース。Rust アプリケーションに組み込むことも、単一ノードサービスとして実行することもできます。Agent OS、単一エージェントアプリ、RAG プラットフォーム、企業ナレッジベース、長期監査可能な記憶を必要とする業務システムに提供します。コアデータベースは**エージェントでも Agent OS でもありません**。LLM 推論、OCR/ASR、ワークフロー制御、ツール実行は行いません。

以下の設計目標が機能の進化とリリースゲートの方向を定めます。

| 目標 | 意味 |
|---|---|
| **正確性** | 確認済みコミットを失わない。クエリ結果を知識・インデックス・モデル・ポリシーのバージョンに束縛する |
| **統一性** | グラフ、全文、ベクトル、時間、出所、権限が canonical ID と `commit_seq` を共有する |
| **説明可能性** | 返されるすべての事実が証拠、出所、時間、衝突記録までたどれる |
| **進化可能性** | 提案、検証、衝突、置換、失効、取消、再計算、履歴追跡をサポートする |
| **予算付きレイテンシ** | 検索と GraphRAG に候補、I/O、メモリ、deadline の予算を設ける。高度なインデックスは既定で保守的 |
| **メモリ超えと継続書き込み** | メモリより大きい単一知識空間を想定し、増分書き込みとバックグラウンド保守がクエリを止めない |
| **セキュリティと運用性** | マルチテナント、権限とフィールド/オブジェクトポリシー、監査、暗号化、バックアップ、復元訓練、読み取り専用レプリカ |

> これらはエンジニアリングの方向性であり、すべての項目が本番認証に到達したという主張ではありません。完了度、検証証拠、残るゲートは下の「現在の状態」を参照してください。

---

## ✨ 主なハイライト

### 1. Evidence-first：事実は文字列ではなく、追跡可能な Claim
外部観測は `ExternalObservation` として入り、レビュー/昇格を経て Claim になります。置換、取消、一括状態遷移、構造化された矛盾関係（Contradiction / support・refute Evidence）、解決記録をサポートします。位置特定可能な証拠がない、または制約を満たさない観測は Verified current view に入りません。

### 2. 知識・記憶・監査・CDC を単一の単調コミット系列に統一
知識、リソース、Agent Memory、監査イベント、Outbox/CDC、実行レシートが単調増加する `commit_seq` を共有します。セグメント WAL、列指向 MVCC、チェックポイント、バックアップ、リカバリパック、読み取り専用レプリカのシードにより、増分消費と一貫した復旧・検証の両方を可能にします。

### 3. 双時間と履歴スナップショット
業務上の**有効時間**とシステムの**記録時間**を区別し、現在ビュー、履歴ビュー、固定コミットスナップショットの読み取りを提供します。今何が真かだけでなく、当時なぜそう判断したかの文脈も保持します。

### 4. 複数経路の検索とグラフ分析を統一ガバナンス
全文（eager/ページド BM25）、ベクトル（正確な oracle/ANN/量子化リランキング）、学習スパース、Claim グラフ、グラフ分析（PageRank/PPR、WCC、コミュニティ、中心性、類似度）、スカラー/範囲・時間統計、RRF 融合が、テナント、認可、スナップショット、リソース予算を共有します。永続インデックスは再構築可能な派生物であり、既定で正確/権威フォールバック経路を保持します。

### 5. GraphRAG と回答検証：結論より先に証拠
グラフ走査、証拠制約、`verify-answer` が協調します。証拠の欠落、矛盾、劣化結果を構造化して返し、類似度上位の断片を事実として包装しません。

### 6. Agent Memory とセマンティック層
Working / Episodic / Procedural / Reflective メモリ、TTL、イベント時間、出所、バージョンと tombstone、フィードバック、レビュー、統合（consolidation）をサポートします。セマンティック層はテナント Context、Shape/Ontology、ProjectionSet、JSON-LD / N-Quads エクスポートを提供します（標準の完全網羅は Partial）。

### 7. 実運用のための設計：セキュリティ、ガバナンス、デプロイ
テナント分離、ポリシーとフィールド/オブジェクト制御、TLS 1.3/mTLS、SPIFFE、OIDC、署名付きケイパビリティトークン、監査とクエリ追跡、暗号化と Retention 機能（一部は Partial）を内蔵します。単一バイナリ `cogniviumd`、非 root コンテナイメージ、Compose 設定、systemd ユニット、Rust/Go/Java/Python/TypeScript の 5 言語 SDK、C ABI、`cognivium-mcp`、gRPC ストリーミングクエリを提供します。

### 8. 厳格なエンジニアリング制約
`unsafe_code = "forbid"`、1 ファイル最大 3,000 行、ポート&アダプタ境界、Engine を唯一の構成ルートとすること。ストレージ形式、API、認可、時間意味論の変更には ADR と復旧テストが必要です。公開リポジトリは ADR の一部を保持し、完全な設計アーカイブは開発リポジトリにあります。

---

## 🏗️ アーキテクチャ概観

| 層 | 主な構成要素 | 責務 |
|---|---|---|
| **知識意味論** | Claim / Evidence / Provenance / Contradiction / 双時間 / Agent Memory / JSON-LD | 何を事実とみなし、どう進化し、どう説明するかを定義 |
| **ストレージカーネル** | セグメント WAL、列指向 MVCC、Delta Run、Manifest、Checkpoint、Backup、Replica Seed、暗号化インスタンス | 永続化、復旧、スナップショット、領域回収、レプリカ管理 |
| **検索とグラフ** | BM25、ベクトル正確検索と ANN、量子化・リランキング、学習スパース、CSR/CSC Claim グラフ、グラフ分析、GraphRAG | 共通予算・認可・スナップショットの下で複数経路の候補想起と再検証 |
| **インターフェースとツール** | HTTP/JSON v1、gRPC `QueryService.StreamPages`、`cognivium-mcp`、5 言語 SDK、組み込み API、C ABI | エージェント、アプリ、サービスに一貫した契約を提供 |
| **ガバナンスと可観測性** | テナントとポリシー、TLS/mTLS/OIDC、監査、`/metrics`、retained-memory 親プール、I/O governor | 実運用で管理可能・制御可能・追跡可能にする |

中核不変条件：

1. クライアントが厳格な成功応答を受け取る前に、完全なトランザクションフレームは安定メディアへ書き込み・同期済みである。
2. WAL ではチェックサムが正しくコミットマーカーのある完全なフレームのみ可視。末尾の半端なフレームは安全に無視され、中央の破損は起動を失敗させる。
3. テナントは認証コンテキストから取得し、リクエスト本文からは取得しない。他テナントのオブジェクトは候補集合に入らない。
4. 返されるすべての事実は少なくとも 1 つの位置特定可能な Evidence に紐づく。ベクトル類似度とテキストヒットは想起のみを担当する。
5. インデックスは WAL 状態の派生物であり、破棄して最初から再構築できる。tombstone、TTL、consumer cursor は権威状態で再検証される。

---

## 📊 現在の状態

**現在の段階：Production Preview。GA ではなく、すぐに本番認証済みとして使えるリリースでもありません。**

以下の表は公開版の機能と制約をまとめたものです。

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

### 検証と規模のスナップショット（2026-12-21）

- 開発バッチ（2026-12-21）のデフォルト workspace **7102 通過 / 194 無視**、全 feature **7432 通過 / 209 無視**、いずれも失敗 0 件。物理メディア、大規模負荷、長期運用の証拠は専用ゲートで管理します。
- CI ワークフローは x86-64 とネイティブ ARM64 の quality ジョブ、およびバックアップ/グラフ/スクラブ成果物のクロスアーキテクチャ相互運用チェックを定義しています。ただし、領域ごとのネイティブ ARM64 実行・性能・メディア認証は要件マトリクスで項目別に追跡されています。

### 性能とテストの記録

[匿名化済みの性能レポートとテスト記録](docs/performance-reports-and-evidence.tar.gz)を展開すると、`docs/performance-reports/` と `docs/evidence/` に JSON と CSV の測定結果が入っています。ローカルパス、原文、個人情報は除去済みです。過去のハッシュは元の入力に対するもので、匿名化したファイルの検証には使えません。

### 主な未クローズゲート

- **物理 HDD** でのコールド/ウォーム読み取り、書き込み、保守、混合負荷の 30 ペア認証（現在の多くの計測は永続仮想ディスクや共有ホスト由来で、外挿できません）。
- 全コンポーネントの**ネイティブ ARM64** 実行、性能、クロスアーキテクチャ相互運用、障害証拠。
- **24 時間 / 7 日 / 30 日ソーク**、実電力断、デバイス書き戻し失敗/ENOSPC、ハードウェア障害マトリクス。
- 完全な Engine State と残るメモリ owner の親予算への統合、制御された cgroup/RSS の過メモリ証明。
- 完全な typed columnar projection、JSON-LD/RDF 標準の全網羅、全入口でのオブジェクトポリシー必須消費。
- 暗号化レプリケーションの完全な inventory/retention/ack/reclaim、Retention 全ライフサイクル、外部バックアップ証明、KMS 運用境界。
- 独立セキュリティ監査/ペネトレーションテスト、サプライチェーン SBOM/署名、リリース認証、外部不変監査/WORM。

### 既知の境界と非目標

- 独自の Query Language と DataFusion によるオプションの読み取り専用 SQL を提供します。認可されたスナップショット、明示的な予算、構造化フィルター、検索プッシュダウンに対応します。対応操作は SDK ガイドを参照してください。
- 現在、分散シャーディング、合意形成、自動フェイルオーバー、マルチノード多書き込みはありません（静的単一プロセスマルチ DB は最大 32 のプライベートカタログをサポートし、各 DB に独立したリスナー/設定を持ちます）。
- メモリガバナンスは多くの重要 owner をカバーしますが、**プロセス全体の RSS のハード上限ではありません**。一部の一時コレクション、socket/TLS バッファ、クライアントバッファは親プール外に残る可能性があります。
- 保守的な既定値：Raw ページコーデック、正確なベクトル oracle、ポイントフィルタは既定オフ、高度な永続インデックスは明示的 build/activate が必要、オフライン学習スパースモデルは既定オフ。
- 物理メディア、モデル品質、テール遅延、性能 SLA、長期安定性には個別の検証が必要です。

---

## 🚀 クイックスタート

必要条件：Linux、Rust ツールチェーン **1.98.1**（[`rust-toolchain.toml`](rust-toolchain.toml) で固定、CI では `./scripts/check-rust-toolchain.sh` が検証）。永続テストと本番データには `/tmp` ではなく専用の永続ボリュームを使用してください。

### 1. ビルドとローカル起動

```bash
git clone https://github.com/doiito/CogniviumDB.git
cd CogniviumDB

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

本番の最小権限構成では、`0400` または `0600` の非シンボリックリンクなプライベートファイルを推奨します。本番ビルドには `cargo build --locked --profile production --bin cogniviumd` を使用できます。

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

`verify-backup` はデータベースを開かず、マニフェストとファイルを読み取り専用で確認します。復元訓練では新しい復元ディレクトリで通常の `verify` と業務チェックを実行してください。

### 4. MCP（stdio）の使用

```bash
cargo build --release --locked --bin cognivium-mcp
export COGNIVIUM_API_TOKEN='replace-with-a-scoped-token'

./target/release/cognivium-mcp \
  --base-url http://127.0.0.1:8080 \
  --allow-insecure-loopback
```

既定ツールはすべて読み取り専用です。書き込みツール、ガバナンス/Retention 管理ツールは `--tools` による明示的な allowlist 有効化が必要です。書き込み操作は契約に従い呼び出し側が生成した安定した `idempotency_key` を伴います（一部の読み取り専用管理ツールは冪等キーを受け付けません）。本番では HTTPS と明示的な CA/mTLS マテリアルを使用し、`--allow-insecure-loopback` を渡さないでください。

### オプションの読み取り専用 SQL ビルド

既定のリリースバイナリと公開 Docker イメージはネイティブクエリエンジンを使用します。SQL が必要な場合は、リポジトリで固定された GCC 14.2.0 と Rust 1.98.1 で `sql` feature を有効にしてください。

```bash
cargo build --locked --profile production --features sql --bin cogniviumd
```

有効化後は `POST /v1/query/sql` と gRPC `SqlService.Execute` を利用できます。既存の認可コンテキストで SQL、`max_rows`、`max_scan_rows`、`deadline_ms` を指定します。[5 言語 SDK ガイド](sdk/README.md) と [SQL gRPC 契約](proto/cognivium/query/v1/sql.proto) を参照してください。

### 5. Docker で起動する

[GitHub Releases](https://github.com/doiito/CogniviumDB/releases) から Linux x64 版と ARM64 版および `SHA256SUMS` を取得し、`sha256sum -c SHA256SUMS` で検証できます。Docker はホストのアーキテクチャを自動選択します。以下の例では Linux の Docker Engine、OpenSSL、curl と空きポート 8080 が必要です。

```bash
export COGNIVIUM_TOKEN="$(openssl rand -hex 32)"
export COGNIVIUM_API_KEYS="${COGNIVIUM_TOKEN}=tenant-a"
image=ghcr.io/doiito/cogniviumdb:preview
docker pull "$image"
docker run -d --name cogniviumdb --network host \
  --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  --tmpfs /tmp:size=64m,mode=1777 \
  -e COGNIVIUM_API_KEYS \
  --mount type=volume,source=cognivium-data,target=/var/lib/cognivium \
  "$image"
curl --fail --retry 10 --retry-connrefused --retry-delay 1 http://localhost:8080/health/ready
```

起動後は上記の書き込みと検索の例で `-H "Authorization: Bearer $COGNIVIUM_TOKEN"` を指定します。`docker logs cogniviumdb` でログを確認できます。`docker stop cogniviumdb && docker rm cogniviumdb` でコンテナを削除してもデータは `cognivium-data` ボリュームに残ります。次回も同じボリュームと鍵を使用してください。

[Compose](compose.yaml) を使う場合は上記の鍵を環境変数に設定し、リポジトリのルートで `docker compose up -d` を実行します。停止には `docker compose down` を使います。Compose は独立したボリュームを使いますが、ポートが重なるので同時には起動できません。Compose のタグは `preview` です。運用時にはバージョンまたはダイジェストを固定してください。

[イメージ](Dockerfile) は UID 10001 で実行します。ホストネットワークを使い、既定ではループバックだけで待ち受けます。外部接続やブリッジネットワークには TLS 設定と証明書をマウントし、`COGNIVIUM_TLS_CONFIG_FILE` と `COGNIVIUM_LISTEN` を設定します。本番では環境変数の鍵を読み取り専用の `COGNIVIUM_API_KEYS_FILE` に切り替え、インスタンスごとに専用のボリュームを用意してください。

---

## 🔌 連携サンプル

[Codex、OpenCode、DeepSeek Harness、Dify、n8n の実行可能なサンプル](integrations/README.md)を用意しています。リリース版 `cogniviumd` を `PATH` に追加し、Python 3.11 以降を使用してください。ポート 18432 を空け、リポジトリのルートで実行します。

`v0.1.0-preview.2` と `v0.1.0-preview.3` の x64 GNU 版には glibc 2.39 が必要です。更新後の x64 リリースワークフローでは、公開前に glibc 2.34 との互換性を検証します。ARM64 版と外部モデルライブラリの動作要件は個別に確認してください。Docker イメージにはサーバーの実行に必要なライブラリが含まれています。

```bash
mkdir -p target/integration-demo
export TMPDIR="$PWD/target/integration-demo"
python3 -B integrations/demo.py --check
python3 -B integrations/demo.py
```

別のターミナルで、起動時に表示される `. …/env.sh` コマンドを実行します。`python3 -B integrations/codex/check.py` または `python3 -B integrations/opencode/check.py` で実際のクライアント経由のツール呼び出しを検証できます。Dify は [`search.yml`](integrations/dify/search.yml)、n8n は [`search.json`](integrations/n8n/search.json) をインポートし、生成された読み取り専用の認証情報を設定してワークフローを実行します。`aurora` と `comet` はそれぞれ開発メモを一件、`nebula` は空の配列を返します。全リクエストに検索予算を明示し、書き込み用の認証情報は起動プログラムのみが保持します。依存関係、隔離実行、失敗ケース、後片付けは連携ガイドを参照してください。自動検証は外部モデル不要です。対話型 Agent を使う場合はモデルを設定してください。

**DeepSeek Harness** は Node 24.22.3 と `@deepseek-ai/dsh@0.3.0-rc.4` を使い、上記の別ターミナルで `python3 -B integrations/deepseek-harness/check.py` を実行します。インストールと、生成済み MCP 設定を読み込む `dsh web` の起動方法は[Harness 連携ガイド](integrations/README.md#deepseek-harness)を参照してください。実際の Harness ツール実行パイプラインを、外部モデルなしで検証します。

`main` の完全な CI が成功すると、Linux の二つのアーキテクチャ向けパッケージと公開 GHCR イメージを自動公開し、`preview` タグを更新します。安定版はバージョンタグで公開します。

---

## 🗺️ ロードマップ（方向性であり約束ではありません）

以下の方向性は現在のリポジトリ状態、および開発リポジトリの要件追跡マトリクスと `proposal/` の設計文書に基づいています。優先度と時期は変更される可能性があります。**設計文書やブランチの存在は、機能が納品済みであることを意味しません。**

### 短期：Production Preview → GA のハードゲートを閉じる

- **物理 HDD** のコールド/ウォーム読み取り、書き込み、保守、混合負荷の 30 ペア認証を完了し、ゲート通過までは Raw/正確/互換の既定値を維持する。
- 各コンポーネントの**ネイティブ ARM64** 実行、性能、クロスアーキテクチャ相互運用、障害証拠を完了する。
- **24h / 7d / 30d ソーク**、実電力断/ENOSPC/ハードウェア障害マトリクス、独立セキュリティ監査を完了する。
- **暗号化レプリケーションと Retention の全ライフサイクル**（完全な retained inventory、retention/ack/reclaim、外部バックアップ証明、KMS 運用境界）を収束させる。
- Engine State と残る owner を共通の親メモリ予算に統合し、完全な typed columnar projection と JSON-LD/RDF 標準全網羅を進める。
- コールドリード、初回時間バケット、正確フォールバック、SQL/分析プッシュダウン、混合負荷のテールレイテンシを継続的に最適化し、物理メディアと大規模負荷での検証を拡充する。

### 中期：検索、グラフ分析、知識進化の効率

- 大規模ナレッジグラフ向けの階層的ハイブリッドインデックスと統計高速化（開発リポジトリの `proposal/` にある **KG-PathBWT**：パスインデックス、統計の物化、動的更新、クエリルーティング）をプロトタイプとゲート検証で評価する。
- マルチベクトルフィールド、マルチモーダル拡張、グラフ–ベクトル融合ストレージなどの提案方向を探索する。候補最適化は、正確性 oracle、リソース保存則、物理メディア、二重アーキテクチャのゲートを通過してから既定経路に昇格する。
- 公開実装の通常 DB 分析、名前付きグラフ、ネイティブ API/セッション、中国語の密・疎ベクトルと全文のハイブリッド検索を継続的に検証する。

### 長期：エコシステムとマルチノード機能

- 分散シャーディング、合意形成、自動フェイルオーバー、オンライン多書き込みレプリケーションは現在**未納品**であり、別途の設計と認証が必要です。現在のレプリケーションとレプリカ管理は明示的な運用者管理ワークフローです。
- SDK の完全な typed API/管理 API 対応、バージョン間互換マトリクス、パッケージ署名/SBOM、サプライチェーン検証を拡充する。
- サンプル、デプロイテンプレート、多言語ドキュメント、コミュニティ統合を増やす。実運用のフィードバックと検証データを歓迎します。

---

## 📚 ドキュメント

| ドキュメント | 内容 |
|---|---|
| [アーキテクチャ概要（英語）](docs/wiki/ARCHITECTURE_OVERVIEW.en.md) | リポジトリ内の Wiki。階層構造、データモデル、読み書きの処理経路 |
| [連携サンプル](integrations/README.md) | Codex、OpenCode、Dify、n8n の設定・実行・検証手順 |
| [`CHANGELOG.md`](CHANGELOG.md) | 元の README から移した履歴状態・検証・リリース追跡記録 |
| [`docs/performance-reports-and-evidence.tar.gz`](docs/performance-reports-and-evidence.tar.gz) | 匿名化済みの性能レポートとテスト記録 |
| [`sdk/README.md`](sdk/README.md) | 5 言語 SDK ガイド、TLS フィールド、プロトコル契約 |
| [`proto/cognivium/query/v1/query.proto`](proto/cognivium/query/v1/query.proto) | gRPC ストリーミングクエリ契約 |

開発リポジトリには `docs/SQL_AND_ORDINARY_OPERATIONS.md`、`docs/PRODUCTION_COMPLETION_PLAN.md`、`proposal/` も含まれますが、公開ソースエクスポートには含まれません。

---

## 🤝 コントリビューションとサポート

CogniviumDB はまだプレビュー段階であり、実際の試用フィードバック、クロスプラットフォーム検証、質の高い貢献が重要です。

- **試用と問題報告**：コミット、OS/アーキテクチャ、コマンドと設定、期待結果と実際の結果、最小再現を含む再現可能な issue を提出してください。実際の秘密情報や顧客データを含めないでください。
- **コードやドキュメントへの貢献**：まず [`CONTRIBUTING.md`](CONTRIBUTING.md) を読んでください。ストレージ形式、API、認可、時間意味論の変更には ADR、互換性説明、復旧テストが必要です。提出前に関連ゲートと `./scripts/verify.sh` を実行してください。
- **性能変更**：正しさの差分、データ規模、レイテンシ分位点、ハードウェア/メディア情報を提示してください。共有ホストや仮想ディスクの結果を物理 HDD/ネイティブ ARM64 の結論として扱わないでください。
- **Partial 項目への貢献**。実機 HDD、ARM64、長期運用、SDK の例、翻訳、ドキュメントの検証を歓迎します。
- **セキュリティ開示**：公開 issue で脆弱性を開示しないでください。[`SECURITY.md`](SECURITY.md) に従い、GitHub Security Advisories の非公開窓口から再現手順、影響バージョン、修正案を報告してください。
- **プロジェクト支援**：エージェント/RAG や監査可能なナレッジベースの用途に役立つ場合、スター、同僚への共有、実ハードウェアでの検証、issue や設計議論を通じた Preview ゲートの解消への協力をお願いします。

---

## 📄 ライセンス

[Apache License 2.0](LICENSE) の下で提供されています。
