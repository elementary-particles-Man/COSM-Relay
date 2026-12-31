# COSM-RELAY-IMPLEMENT-004 完了報告書（LAN版製品完成）

- **WORK_ID**: `COSM-RELAY-IMPLEMENT-004`
- **対象リポジトリ**: `elementary-particles-Man/COSM-Relay`
- **BASE_COMMIT**: `c976bef2babe2ba4da41bd6bd2ebcba9c5ed22fc`
- **標準待受・設定**: `0.0.0.0:18100` (`profile=lan`), MLA標準ポート `18000`, `config/cosm-relay.json`
- **無改変保全**: `COSM-CLEAR`, `MLA`, `CSE-Guard` 本体、およびユーザー管理ファイル (`AGENTS.md`, `SKILLS.md`, `scratch/*`)

---

## 1. 実装・是正内容

| 項目 | 対象ファイル | 内容 |
|---|---|---|
| **正規セッション生成** | `src/mcp_http.rs` | `initialize` のみを正規のセッション生成経路に限定。未指定・未知・失効済み `Mcp-Session-Id` からの `tools/call` / `tools/list` / `notifications/initialized` は暗黙生成せず **`404 Not Found`**（JSON-RPC `-32001`）で明示拒否。 |
| **アイドル期限切れ解放** | `src/transport.rs`, `src/config.rs`, `config/cosm-relay.json` | `McpSessionEntry { subject_slot, last_active, in_flight_ops }` とバックグラウンド reaper (`reap_expired_mcp_sessions`) を実装。期限は JSON の `mcp.session_idle_timeout_secs`（既定 `300` 秒、`0` は `exit 2` 拒否）で変更可能。失効時は Presence・所有動的経路・通知メールボックスを自動解放。`relay/status` に `mcp_sessions` を公開。 |
| **処理中配送の保護** | `src/mcp_http.rs`, `src/transport.rs` | RAII `McpOpGuard` により `tools/call` 実行中は `in_flight_ops > 0` を保持し、reaper は処理中セッションを解放しない。`DELETE` 時は `in_flight_ops > 0` の場合 `409 Conflict` を返して処理中破壊を防止。 |
| **Origin 検証** | `src/mcp_http.rs` | `Origin` ヘッダが存在する場合、`localhost` または `LanGate::allow_peer(ip)` を満たす LAN IP のみ許可し、WAN IP や `null` は **`403 Forbidden`** で拒否（非ブラウザ MCP クライアントの `Origin` なし接続は許可）。 |
| **配備・運用手順** | `README.md` | LAN 利用者の接続 URL (`http://<LAN_IP>:18100/mcp`)、起動・停止手順、`mcp.session_idle_timeout_secs`、Origin 制約、`DELETE` 仕様を明記。 |

---

## 2. 最終回帰・検証結果

### 2.1 ビルド・静的検査・回帰試験

- `cargo clippy --offline --features mla-tmpfs-core --lib --bins -- -D warnings`: **PASS** (`cosm-relay` 警告ゼロ; 外部依存 `memlib2ai-core` の既存警告2件は無改変)
- `cargo test --offline --features mla-tmpfs-core`: **PASS** (`rev3_1_acceptance` 5/5)
- `cargo build --release --offline --features mla-tmpfs-core`: **PASS** (`target/release/cosm-relay`)

### 2.2 実 Release バイナリ E2E 検証（`192.168.234.7`）

| 検証項目 | 結果 |
|---|---|
| `mcp.session_idle_timeout_secs=0` 拒否 | **PASS** (`exit=2`) |
| 未指定・偽造 `Mcp-Session-Id` からの `tools/call` | **PASS** (`404`, `mcp_sessions=0`, 暗黙生成なし) |
| `Origin` 検証 (`WAN` / `null` / `LAN`) | **PASS** (`WAN=403`, `null=403`, `LAN=200`) |
| クライアント異常終了後の自動失効・資源解放 (`timeout=1s`) | **PASS** (`mcp_sessions=0`, `routes=0`, `connection_count=0`, 失効後 `404`) |
| 処理中保護（`1.4s` 遅延宛先 > `1s` 期限） | **PASS** (期限超過後も `Delivered`・byte完全一致完了) |
| CLEAR 無応答時の連続 100 件 MCP 配送 | **PASS** (`100/100` byte完全一致, `mla_allocs=0`, `used_bytes=0`, `VmRSS=2920 kB`, `queued=100`, `dropped=0`) |
| MLA 容量不足（`capacity_bytes=256` へ 1 KB 投入） | **PASS** (`isError=true`, `mla_stage_error:CapacityExceeded`) |

---

## 3. 残存・対象外事項

- **MLA 登録**: 本セッション環境に MLA 登録ツールが接続されていないため、ADMIN 登録用の原本パス・SHA-256 を最終報告へ提示する。
- **対象外**: WAN ゼロトラスト拡張、CLEAR / MLA / CSE-Guard 本体の変更。
