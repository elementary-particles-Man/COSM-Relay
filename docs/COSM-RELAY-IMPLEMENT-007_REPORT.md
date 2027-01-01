# COSM-RELAY-IMPLEMENT-007 完了報告書

- **WORK_ID**: `COSM-RELAY-IMPLEMENT-007`
- **対象リポジトリ**: `elementary-particles-Man/COSM-Relay`
- **BASE_COMMIT**: `1edb95cdfe577292b32368da815fef54b7cb902b`
- **保全事項**: LAN 性善説、0.0.0.0:18100、JSON 設定集約、OAuth Gate、本番 MLA、Cloudflare Quick Tunnel、ユーザー管理ファイル (`AGENTS.md`, `SKILLS.md`, `scratch/*`)

---

## 1. 是正内容（受信取得 ≠ コミット、明示 ACK による Delivered 確定・原文解放）

| 項目 | 対象ファイル | 内容 |
|---|---|---|
| **配送トランザクション状態機械** | `src/transport.rs` | `DeliveryTxState` (`Accepted` / `Fetched` / `Delivered` / `Expired`) を導入。`FinishedTxLedger`（有界 `MAX_ACKED_TX_HISTORY=2048`、メタデータのみ・原文保持ゼロ）で冪等性と状態照合を管理。 |
| **`relay_recv` 非破壊化** | `src/transport.rs`, `src/mcp_http.rs` | 取得時にキューから削除せず、MLA Lang専用 tmpfs 上の原文も解放しない。状態を `Fetched` へ遷移させ、`delivery_id` と `received_confirmed: false` を返却。再取得可能。 |
| **`relay_ack` 追加** | `src/transport.rs`, `src/mcp_http.rs` | 受信主体＋現在所有セッション (`owner_session`) を検証し、`Delivered` 確定・`FinishedTxLedger` 記録・`mla.release_tx` 1回解放を実行。重複 ACK は冪等成功（二重解放なし）、他主体 ACK は `forbidden_not_recipient`、旧セッション遅延 ACK は `stale_or_detached_session` で拒否。 |
| **`relay_tx_status` / `relay_expire` 追加** | `src/transport.rs`, `src/mcp_http.rs` | `relay_tx_status` で ACK 応答喪失・再接続・再起動後の配送状態照合が可能（喪失時は `NotFound`, `body_retained: false`）。`relay_expire` でのみ明示失効 (`NotDelivered`)・原文解放を実施。 |
| **セッション寿命と未コミット配送寿命の分離** | `src/transport.rs` | 一時切断・アイドル失効時は `mcp_inboxes` の原文を解放せず `owner_session` を detach する。同一主体の再接続 (`relay_register`) で再バインドし、未コミット配送をそのまま照合・取得・ACK 可能。 |
| **文書反映** | `README.md` | 非破壊 `relay_recv` → 明示 `relay_ack` → `Delivered` 確定・解放、`relay_tx_status`、`relay_expire` 契約を明記。 |

---

## 2. 受入試験結果（T01〜T15・Release 実バイナリ）

- `cargo clippy --offline --features mla-tmpfs-core --lib --bins -- -D warnings`: **PASS** (`cosm-relay` 警告ゼロ)
- `cargo test --offline --features mla-tmpfs-core`: **PASS** (`rev3_1_acceptance` 5/5)
- `cargo build --release --offline --features mla-tmpfs-core`: **PASS**

| ID | 検証内容 | 結果 |
|---|---|---|
| T01 | `Accepted` で MLA tmpfs 原文保持 | **PASS** |
| T02 | `relay_recv` バイト一致・原文保持 (`received_confirmed: false`) | **PASS** |
| T03 | `relay_recv` 再取得で同一原文取得 | **PASS** |
| T04 | `relay_ack` で `Delivered` 確定・tmpfs 解放 | **PASS** |
| T05 | 重複 `relay_ack` 冪等・二重解放なし | **PASS** |
| T06 | `relay_recv` 応答喪失相当（再取得可能） | **PASS** |
| T07 | `relay_ack` 応答喪失後の `relay_tx_status` 照合 | **PASS** |
| T08 | 一時切断・失効後の原文保持・再接続再バインド | **PASS** |
| T09 | 他主体 ACK 拒否 (`forbidden_not_recipient`) | **PASS** |
| T10 | 明示的失効 (`relay_expire`) で `NotDelivered` 確定・tmpfs 解放 | **PASS** |
| T11 | TCP / MCP 共通 `Delivered` 完了契約 | **PASS** |
| T12 | 容量上限 Backpressure (`mla_stage_error:CapacityExceeded`) | **PASS** |
| T13 | 並行 `recv` / `ACK` 状態整合・二重解放ゼロ | **PASS** |
| T14 | Relay 再起動後の喪失状態報告 (`NotFound`, `body_retained: false`) | **PASS** |
| T15 | 点呼・入退室・既存機能回帰なし | **PASS** |


---

## 3. IMPLEMENT-007-A 局所是正（BASE: `279f6dfb24d143b01ac676f74779f561e8dc2f72`）

- **1. TCP 配送契約**: `src/transport.rs` の TCP `deliver_once` 後処理を是正し、`DeliveryOutcome::Unknown`（ACK喪失・応答喪失・通信断）では `mla.release_tx(&tx_id)` を呼ばずに原文を MLA tmpfs に保持。`FinishedTxLedger.uncommitted_tcp` に `DeliveryTxState::Unknown` で記録し、`relay/tx_status` 照合・`relay/expire` 明示失効に対応。
- **2. ACK コミットの原子性**: `relay/ack`・`relay/expire`・`relay/tx_status` をすべて固定ロック順序 (`mcp_inboxes` → `finished_tx`) の同時保持下へ統一し、キュー削除と台帳登録の間の状態消失窓（`NotFound` 露出）を解消。
- **3. 解放結果の正確性**: `FinishedTxMeta` に `released: bool` と `release_error: Option<String>` を追加し、重複 ACK (`idempotent: true`) および `relay/tx_status` で実際の解放結果と `body_retained: !released` を正確に返却（解放失敗時に `released: true` と誤報しない）。
- **追加検証（Release 実バイナリ）**:
  - `cargo clippy --offline --features mla-tmpfs-core --lib --bins -- -D warnings`: **PASS**
  - `cargo test --offline --features mla-tmpfs-core`: **PASS** (5/5)
  - `cargo build --release --offline --features mla-tmpfs-core`: **PASS**
  - `PASS[1+2 tcp-ack-lost+reconcile+expire]`: `Unknown` 原文保持 (`1 -> 0`)・`tx_status` 照合・明示失効成立
  - `PASS[3+4 atomic-ack+parallel-dup-ack]`: `NotFound` 窓ゼロ、1 commit + 5 idempotent
  - `PASS[5 ack-vs-expire]`: 単一終端状態 (`Expired`)・`mla_allocs=0`
  - `PASS[6 release-result-consistency]`: `ack` / 重複 `ack` / `tx_status` 間で `released`・`body_retained`・`staging_release_error` 完全一致（※`LangTmpfs::free` は裏ファイル削除済み時に `Ok` を返す実挙動を確認。実失敗時の `released=false` 伝播経路をコード実装で確認）
