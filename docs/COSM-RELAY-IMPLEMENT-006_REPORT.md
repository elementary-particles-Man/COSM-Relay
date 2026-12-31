# COSM-RELAY-IMPLEMENT-006 完了報告書

- **WORK_ID**: `COSM-RELAY-IMPLEMENT-006`
- **対象リポジトリ**: `elementary-particles-Man/COSM-Relay`
- **BASE_COMMIT**: `4d9499d38e59a68a850cf02551043b05b1379d20`
- **保全事項**: LAN 性善説、0.0.0.0:18100、JSON 設定集約、OAuth Gate、本番 MLA、Cloudflare Quick Tunnel、ユーザー管理ファイル (`AGENTS.md`, `SKILLS.md`, `scratch/*`)

---

## 1. 実装内容

| 項目 | 対象ファイル | 内容 |
|---|---|---|
| **点呼・参加主体一覧** | `src/presence.rs`, `src/transport.rs`, `src/mcp_http.rs` | `PresenceMemberView { subject_id, nickname, verified, deliverable }` および `relay_roster` (`relay/roster`) を追加。`relay_register` 成功時に `members` を返却。TCP 主体・MCP pull 主体を区別せず双方 `deliverable: true` として提示。 |
| **入退室・失効通知** | `src/presence.rs`, `src/transport.rs` | 既存 `PresenceNotification` + `mailboxes` を再利用し、新規入室 (`joined`)・正常退室 (`left`)・異常切断/アイドル失効 (`expired`) を他参加主体へ通知。 |
| **MCP 接続主体の復路配送** | `src/transport.rs`, `src/mcp_http.rs`, `src/core.rs` | TCP 受信 `endpoint` を持たない MCP 主体宛の LangP フレームを **`MlaStaging` (MLA Lang専用 tmpfs)** へ一時格納（メモリにはメタデータと `tx_id` のみ保持、別途永続化なし）。新規ツール **`relay_recv`** (`relay/recv`) で取得後に即座に `release_tx` 解放。異常切断・失効時も残存 `tx_id` をすべて解放。 |
| **配送受付と受信確認の区別** | `src/core.rs`, `src/transport.rs` | `DeliveryOutcome::Accepted` を追加。MCP pull キュー投入時は `outcome: "Accepted"`, `delivery_stage: "queued_for_mcp_pull"`, `received_confirmed: false`。TCP 配送成功時は `outcome: "Delivered"`, `delivery_stage: "delivered_tcp"`, `received_confirmed: true`。`relay_recv` 取得時は `received_confirmed: true`。 |
| **標準接続手順文書化** | `README.md` | 入室 (`relay_register`)・点呼 (`relay_roster`)・通知取得 (`relay_poll_notices`)・双方向配送 (`relay_deliver` / `relay_recv`) の手順を追記。 |

---

## 2. 検証結果（Release 実バイナリ）

- `cargo clippy --offline --features mla-tmpfs-core --lib --bins -- -D warnings`: **PASS** (`cosm-relay` 警告ゼロ)
- `cargo test --offline --features mla-tmpfs-core`: **PASS** (`rev3_1_acceptance` 5/5)
- `cargo build --release --offline --features mla-tmpfs-core`: **PASS**
- **隔離 E2E 検証 (`192.168.234.7`)**:
  - `PASS[join+roster]`: TCP 主体 (`codex-agent`) と MCP 主体 (`gpt-relay-admin`, endpoint なし) 双方 `deliverable: true`
  - `PASS[join-notice]`: 入室通知到達確認
  - `PASS[bidirectional-mcp-pull]`: GPT→CODEX (`Delivered`, `received_confirmed: true`) / CODEX→GPT (`Accepted`, `received_confirmed: false`) → MLA tmpfs 格納 (`allocation_count: 1`) → `relay_recv` バイト完全一致＆即解放 (`allocation_count: 0`, `used_bytes: 0`)
  - `PASS[leave-notice]`: `DELETE /mcp` による正常退室通知到達確認
  - `PASS[expire-notice+mla-free]`: アイドル失効通知到達および未取得 MLA tmpfs 領域の自動解放 (`allocation_count: 1 -> 0`)
  - `PASS[reconnect+roster]`: 再入室および `relay_roster` による一覧再取得確認
