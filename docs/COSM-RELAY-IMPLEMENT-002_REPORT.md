# COSM-RELAY-IMPLEMENT-002 製品起動経路統合・独立監査是正報告書

- WORK_ID: `COSM-RELAY-IMPLEMENT-002`
- リポジトリ: `elementary-particles-Man/COSM-Relay`
- BASE_COMMIT: `2a95f190c957d61463fecab14e40ac168c45fa77`
- 設計正本:
  - [`docs/COSM-Relay_基本設計書_Rev3.1.md`](COSM-Relay_基本設計書_Rev3.1.md)（`a8902cd0a44335836904c55f4df973dec36b83a88c5e5480c053ed832fd25fe6`）
  - [`docs/COSM-Relay_詳細設計書_Rev3.1.md`](COSM-Relay_詳細設計書_Rev3.1.md)（`4d35b04b5e9fdaf93e2a119b63e021c0e598b99f8154a0ff769698416063ea49`）
- 外部固定依存: `COSM-Lang` `38061db`、`COSM-CLEAR` `89ee1e9`（ともに無改変）、`MLA` `LangTmpfsContract`（追加開発なし）

## 1. 監査是正対応表（R01〜R09）

| ID | 是正内容 | 実装箇所 | 検証 | 状態 |
|---|---|---|---|---|
| R01 | 製品 `main.rs` から `LanGate`/`PresenceRegistry`/`MlaStaging`/`ClearCheckpointWorker`/実ルート表を完全接続 | `src/main.rs`, `src/transport.rs` | 実 Release バイナリ 10k TCP E2E | PASS |
| R02 | 明示宛先（`--route NAME=IP:PORT` 等）へ実 TCP 転送し、相手確認応答時のみ `Delivered`。未登録宛先は `NotDelivered` | `src/transport.rs` `run_product_server` | `unk["outcome"]=="NotDelivered"` & 双方向 E2E | PASS |
| R03 | JSON-RPC 2.0/TCP アダプタ契約（LangP 原本を `frame_base64` に格納）と明記し、公式 MCP STDIO/HTTP 互換と混同しない | `src/transport.rs` | ドキュメント・実装確認 | PASS |
| R04 | RAII `SessionGuard` で正常切断・異常切断・タイムアウト時に `PresenceRegistry::disconnect` を確実実行 | `src/transport.rs` | 切断後 `connection_count == 0` / `1` | PASS |
| R05 | `relay/register` / `relay/nickname` を実接続経路に接続、重複通知到達、強制改名・接続拒否なし、自己申告は常に `verified: false` | `src/transport.rs`, `src/presence.rs` | `r2["notices"].len() == 2` / `verified == False` | PASS |
| R06 | 曖昧な文字列連結・100B 切詰めを撤去し、長さ付き `SHA-256` 決定論記録名 `relay-<hex32>`（38B 固定）へ統一 | `src/checkpoint.rs` `deterministic_log_name` | `r06_deterministic_log_name_avoids_ambiguity_and_truncation` | PASS |
| R07 | CLEAR 世代と `msg_seq` 分離、`PendingTicket` 必須フィールド検証（推測補完なし）、状態分離（`Queued`/`PendingAsync`/`RecordedDurable`/`Unknown`/`Unavailable`）、独立バックグラウンド送信スレッド、資格ヘッダ一時バッファゼロ化 | `src/checkpoint.rs` | `t01_t06_t07_t08_real_tcp_langp_mla_clear_worker_e2e` | PASS |
| R08 | 実 Release バイナリを独立起動し、独立 TCP 送受信プロセス間で 10,000 件実通信・双方向・障害系を実測 | 本報告書 §2 | `PROD_E2E_10K: PASS` | PASS |
| R09 | `max_conns`、`MAX_LINE_BYTES`（128 KiB）、`max_in_flight_bytes`、`MAX_TRACKED_CONVS`/`MAX_TRACKED_CLEAR_LOGS`/`MAX_TRACKED_ROUTES` を有界化。外部 I/O 中に全体ロック非保持 | `src/transport.rs`, `src/runtime.rs`, `src/checkpoint.rs` | `t05_slow_destination_isolation_and_no_auto_resend` | PASS |

## 2. P4 実 Release バイナリ実測結果（R08）

独立起動構成：送信クライアント → `target/release/cosm-relay`（642 KB）+ 実 `MLA` `/dev/shm` tmpfs（64 MiB）+ 実 `COSM-CLEAR` Release バイナリ（`89ee1e9`, UDS サービス資格認証） → 独立 TCP 受信サーバ。

- **双方向実配送・原本 byte 完全一致**: **PASS**
- **未登録宛先 `NotDelivered`**: **PASS**（受信しただけで成功を返さない）
- **呼称重複通知到達 & `verified: false` & 切断後解放**: **PASS**
- **`CLEAR` 停止中の配送継続**: **PASS**
- **実 TCP 10,000 件連続配送**: **PASS**
  - 所要時間: **`2.47 s`**（**`4,045.1 frames/s`**）
  - 確定遅延: **`p50 = 0.220 ms` / `p95 = 0.345 ms` / `p99 = 0.731 ms`**
  - Relay メモリ: **`VmRSS = 2,744 kB` / `VmHWM = 2,744 kB`**（累積通信量に対する増加ゼロ）
  - Relay 書込量: `wchar = 2,600,102 B` / **`write_bytes = 0 B`**（独自永続 DB/スプールなし）
  - 残存資源: `mla.allocation_count = 0`, `mla.used_bytes = 0`, `in_flight_bytes = 0`

（参考：単体経路 `t09_unit_10k_frames_constant_memory`: `319.54 ms`, `31,294.7/s` — 製品実測と区別して記録）

## 3. 回帰試験・Release ビルド

- `cargo test --offline --features mla-tmpfs-core --test rev3_1_acceptance`: **5 passed / 0 failed**（`0.38s`）
- Linux Release ビルド（`target/release/cosm-relay`, `--features mla-tmpfs-core`）: **PASS**（`642 KB`, `cosm-relay` 警告ゼロ）

## 4. 対象外（後続工程）

- WAN ゼロトラスト製品実装（`--profile wan` は LAN へ降格せず `exit 2` で拒否）
- Windows ネイティブ対応
- CLEAR 追加開発・CSE-Guard 変更
- MLA 登録・Verify（環境内接続不可のため ADMIN 側登録用に報告書パスと SHA-256 を添付）
