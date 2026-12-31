# COSM-Relay (Rev.3.1 LAN Profile)

**軽量で堅牢な御用聞き。存在の監督官ではない。**

COSM-Lang による存在間通信のための、完全 Rust・完全決定論・Linux 先行の双方向配送基盤です。

## ネットワーク基本方針（LAN共有最優先）

- 標準待受アドレス: `0.0.0.0`（ループバック限定を既定値にしない）
- MCP 標準ポート: `18100`（`http://0.0.0.0:18100/mcp`）
- MLA 標準ポート: `18000`（`http://0.0.0.0:18000`）
- 標準プロファイル: `lan`

LAN 内の他端末・他 AI・他プロセスからの接続・配送を通常運用とします。

## 構成

- `config/cosm-relay.json`: 同梱の標準 JSON 設定ファイル
- `src/config.rs`: JSON 設定読込・厳格検証（未知フィールド拒否、平文資格情報格納禁止、異常時の自動降格なし）
- `src/core.rs`: LangP wire 検証（`TOKEN:u8 | FLAGS:u8 | LEN:u16be | PAYLOAD`）、明示宛先配送、配送/意味受理/実行結果の分離、自動再送禁止
- `src/gate.rs`: 門番（LAN プロファイル、既定 WAN 非公開、自己申告/認証済み識別子の分離、WAN ゼロトラスト拡張境界）
- `src/presence.rs`: 揮発性人数把握（主体数/接続数分離、切断時即解放）・呼称優先順位（1.本人希望 2.人間側表示設定 3.識別用暫定表示）・重複通知
- `src/staging.rs`: MLA `LangTmpfsContract` 接続（処理中トランザクションのみ保持、配送後即解放）
- `src/checkpoint.rs`: `COSM-CLEAR` (`89ee1e9`) Linux UDS 最小進行記録（ロック分離、本文・資格・呼称の強制永続化なし、有界キュー、サービス資格認証＋`<REDACTED>`）
- `src/mcp_http.rs`: Streamable HTTP MCP サーバ（MCP `2025-03-26`, `initialize` / `notifications/initialized` / `tools/list` / `tools/call` / `DELETE`、JSON の `mcp.endpoint` で厳密ルーティング）
- `src/service_directory.rs`: 揮発性・有界サービス所在台帳（BRG-ECO-RELAY-REQ-001、`relay_service_register` / `update` / `resolve` / `list` / `changes`）
- `src/transport.rs`: 共通ディスパッチャ (`dispatch_relay_method`) による Streamable HTTP MCP・TCP JSON-RPC 2.0 の一本化（同一ポート `0.0.0.0:18100` 自動判別）
- `src/runtime.rs`: 統合ランタイム・再接続認識照合支援（自動再送・巻き戻しなし）
- `src/main.rs`: CLI エントリポイント（`--config <PATH>` 対応）

## ビルド・試験

```bash
cargo clippy --offline --features mla-tmpfs-core --lib --bins -- -D warnings
cargo test --offline --features mla-tmpfs-core -- --nocapture
cargo build --release --offline --features mla-tmpfs-core
```

## JSON 設定ファイルと起動・運用

標準設定ファイル: [`config/cosm-relay.json`](config/cosm-relay.json)

```bash
# 標準設定ファイルで起動（0.0.0.0:18100, profile=lan）
./target/release/cosm-relay serve

# 任意の JSON 設定ファイルを指定して起動
./target/release/cosm-relay serve --config /path/to/my-relay.json

# 一時的な CLI 上書き（再コンパイル不要）
./target/release/cosm-relay serve --config config/cosm-relay.json --listen 0.0.0.0:18101
```

### 設定項目一覧

| キー | 既定値 | 説明 |
|---|---|---|
| `profile` | `"lan"` | 接続プロファイル（`"lan"` のみ実装済み。異常時は自動降格せず終了コード 2） |
| `listen_addr` | `"0.0.0.0"` | 待受 IP アドレス（ループバック限定は既定にしない） |
| `listen_port` | `18100` | 待受ポート（競合時は別ポートへ自動変更せず終了コード 1） |
| `mcp.url` | `"http://0.0.0.0:18100"` | **案内・表示用**（外部クライアント向け公開案内 URL。実待受は `listen_addr:listen_port` で決定） |
| `mcp.endpoint` | `"/mcp"` | **実動作反映**（Streamable HTTP MCP の厳密待受パス。不一致パスは `404`） |
| `mcp.session_idle_timeout_secs` | `300` | **実動作反映**（MCP アイドルセッション期限・秒。`0` は拒否。失効時は Presence・動的経路・通知領域を自動解放し、処理中配送は `in_flight_ops` により保護） |
| `mla.url` | `"http://0.0.0.0:18000"` | **案内・表示用**（MLA HTTP サービス参照 URL。Relay 処理中一時領域は `LangTmpfs` 契約の `mla.root` を使用し HTTP とは混同しない） |
| `mla.root` | `"/dev/shm/cosm-relay-mla"` | **実動作反映**（MLA `LangTmpfs` 作業領域パス。未設定は `null`） |
| `mla.capacity_bytes` | `67108864` | **実動作反映**（MLA `LangTmpfs` 上限容量・bytes） |
| `clear.socket` | `null` | CLEAR UDS ソケットパス（3項目すべて指定かすべて `null`） |
| `clear.service_uid` | `null` | CLEAR サービス資格 UID |
| `clear.credential_file` | `null` | CLEAR サービス資格ファイルパス（**平文資格情報の JSON 直書き禁止**） |
| `clear.kind` | `"mcp"` | CLEAR 記録種別 |
| `clear.namespace` | `"relay-cp"` | CLEAR 記録名前空間 |
| `clear.queue_capacity` | `1024` | 非同期進行記録キュー上限 |
| `allow_cidrs` | LAN/Private CIDR 一覧 | 許可する LAN CIDR 範囲 |
| `static_routes` | `{}` | 管理者設定の固定配送経路（`{"peer": "192.168.1.10:18100"}`） |
| `limits.max_conns` | `256` | 最大同時接続数 |
| `limits.max_in_flight_bytes` | `67108864` | 配送中データ上限（bytes） |
| `forward_timeout_ms` | `5000` | 転送先タイムアウト（ms） |

## 起動・停止・LAN 利用手順

- **ヘルスチェック (`GET`/`HEAD /health`, `/healthz`)**:
  - 認証不要・読取専用で生存状態、バージョン（`CARGO_PKG_VERSION`）、`relay_instance_id`、`mcp_endpoint`、LangP 正本定数（`cosm_langp`）および各機能有効状態を返します。
  - **注意**: Health 応答は生存・構成・通信仕様の通知であり、外部サービスの到達性保証ではありません（`reachability_note: "liveness_and_spec_only"`）。
- **標準接続手順（点呼・入退室・双方向会話）**:
  1. MCP クライアントは `initialize` でセッションを開始し、`relay_register`（`subject_id`, `nickname?`, `endpoint?`）で入室します。TCP 受信 `endpoint` を持たない MCP 主体も `deliverable: true`（MLA Lang専用 tmpfs 経由の `relay_recv` 取得）として扱われます。
  2. `relay_register` 成功時に現在の参加主体一覧（`members`: `subject_id`, `nickname`, `verified`, `deliverable`）が返されます。再接続時や任意の時点では `relay_roster` で点呼（一覧再取得）が可能です。
  3. 他主体の入室・正常退室・異常切断（セッション失効）は `relay_poll_notices` で通知を受け取れます。
  4. TCP 主体・MCP 主体の双方へ `relay_deliver` で LangP フレームを送信できます。
     - TCP 配送成功: `outcome: "Delivered"`, `delivery_stage: "delivered_tcp"`, `received_confirmed: true`
     - MCP pull 受付: `outcome: "Accepted"`, `delivery_stage: "queued_for_mcp_pull"`, `received_confirmed: false`, `delivery_id` 返却（本文は MLA tmpfs に保持）
  5. MCP 主体は `relay_recv` で待機中フレームを**非破壊取得**（`state: "Fetched"`, `received_confirmed: false`、原文は tmpfs に保持されたまま再取得可能）します。
  6. 受信主体が **`relay_ack({ "delivery_id": ... })`** を明示呼出して初めて `Delivered` 確定・MLA tmpfs 原文解放となります（冪等・二重解放なし）。状態照合は `relay_tx_status`、明示的失効は `relay_expire` を使用します。
  7. 一時切断・セッション失効では未コミット原文を解放せず、再接続後に同一主体が `relay_register` で再バインドして照合・取得・確定できます（旧セッションの遅延 ACK は拒否）。
- **起動**:
  ```bash
  ./target/release/cosm-relay serve --config config/cosm-relay.json
  ```
- **LAN 利用者の MCP 接続 URL**:
  - サーバーの LAN IP を `<LAN_IP>`（例: `192.168.234.7`）として、以下に接続します。
  - `http://<LAN_IP>:18100/mcp`
  - セッション開始は必ず `initialize` を使用します（未成立・失効済み `Mcp-Session-Id` からの `tools/call` は `404` で明示拒否されます）。
  - ブラウザ等の `Origin` ヘッダ付きリクエストは、`localhost` / ループバック / `allow_cidrs` 許可 IP のみ受け入れます（WAN Origin は `403`）。
- **正常終了・停止**:
  - 稼働プロセスへ `SIGINT` (`Ctrl+C`) または `SIGTERM` を送信して停止します。
  - Relay は処理中以外の通信本文を保持しないため安全に停止・再起動できます。
  - 個別 MCP セッションを明示終了する場合は `DELETE /mcp` に `Mcp-Session-Id` ヘッダを付与します（処理中配送がある間は `409 Conflict`）。

### 設定変更方法

URL・IP アドレス・ポート・許可範囲・固定経路・資源上限・タイムアウトは `config/cosm-relay.json`（または `--config` 指定ファイル）を編集して再起動するだけで反映されます。**ソースコード変更や再コンパイルは不要**です。

- 不正 JSON、未知フィールド（平文資格情報キー混入等）、不正 CIDR/アドレス、部分的な CLEAR 設定は明示エラー（`exit 2`）で拒否します。
- ポート競合時に別ポートへ自動変更しません（`exit 1`）。
- 設定異常時にループバック（`127.0.0.1`）へ自動降格しません。
- 停止時は処理中以外の本文を保持しないため安全に停止可能です。
- CLEAR 停止時や記録キュー満杯時も通信を継続し、`checkpoint` 統計と通知で確認できます。

## 設計正本

- [`docs/COSM-Relay_基本設計書_Rev3.1.md`](docs/COSM-Relay_基本設計書_Rev3.1.md)
- [`docs/COSM-Relay_詳細設計書_Rev3.1.md`](docs/COSM-Relay_詳細設計書_Rev3.1.md)
- [`docs/COSM-RELAY-IMPLEMENT-003_REPORT.md`](docs/COSM-RELAY-IMPLEMENT-003_REPORT.md)
