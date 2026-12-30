# COSM-RELAY-LINUX-COMPLETION-001 完了報告書

- WORK_ID: `COSM-RELAY-LINUX-COMPLETION-001`
- リポジトリ: `elementary-particles-Man/COSM-Relay`
- BASE_COMMIT: `d45236399a109fb72a03a8f01da42801f00313bb`
- 対象プラットフォーム: Linux 先行
- 連携依存:
  - `COSM-CLEAR`: commit `1735031e08f3251c9a185997ff4ffb70da3bbdb4`（実 Linux UDS IPC、OS非依存版 Rev.3）
  - `MLA`: `MLA-LANG-TMPFS-001 Rev.1`（`67,108,864` bytes、`mla-tmpfs-core` 経由で実 `memlib2ai_core::lang_tmpfs::LangTmpfs` 接続、MLA側追加実装なし）
  - `COSM-Lang`: 既存 `cosm_langp`（改変なし）
  - `core-dbd` / `TUFF-DB` への依存追加: なし

## 1. R1/R2 CLEAR 実接続アダプタ実装

- 新設 [`src/rev2_clear_uds.rs`](../src/rev2_clear_uds.rs)（[`src/lib.rs`](../src/lib.rs) に公開モジュール追加）。
- `COSM-CLEAR` の `[u32 BE length][payload bytes]` フレーム契約に準拠し、以下を実装:
  - 保護ファイル経由のサービス資格認証（`auth_kind: "service"`、Drop 時ゼロ化、環境変数・argv 禁止）。
  - `append` ヘッダ（最大 4 KiB）送信 → `{"ok":true,"ready":true}` 許可応答確認 → 原本バイト列を改変せず生フレーム送信。
  - 実 Receipt 照合（`instance`、`target`、`operation_id`、`confirmed_generation == expected + 1`、`added_bytes`、`durable == true`）。
  - `UNKNOWN_COMMIT`（code 8）・`STALE`（code 9）・通信断時は `ClearAck::Unknown` として未確定記録を保持し、無条件再投入を禁止。
  - `ALREADY_COMMITTED`（code 12）時は直後に `receipt` 照会（`query`）で実 Receipt を照合。
  - 確定前の記録・MLA 領域解放を禁止。
- `CODE-AUDIT-001` の全是正成果を維持し、旧 Task/Worker 系や独自領域管理の再導入なし。

## 2. R3 Linux 実機統合試験（モックなし）

[`tests/rev2_real_linux_e2e.rs`](../tests/rev2_real_linux_e2e.rs) にて、実 `COSM-CLEAR` Release バイナリ・実 Linux UDS・実 `MLA`（`/dev/shm` tmpfs、64 MiB）・実 `COSM-LangP` 断片化双方向フレームを統合検証:

- 双方向配送（`peer-a -> peer-b` / `peer-b -> peer-a`）: **PASS**
- `CLEAR` 復元バイト列（管理者 `export`）と送信原本の byte 完全一致: **PASS**
- 配送確定（`DeliveredUnrecorded`）と記録確定（`ClearAck::Confirmed`）の状態分離: **PASS**
- 記録確定後の Relay 記録解放・MLA 領域解放（`allocation_count = 0`, `used_bytes = 0`）: **PASS**
- `CLEAR` 停止時の障害挙動（`ClearAck::Unknown`、記録保持・再配送なし・MLA 未解放）: **PASS**
- `CLEAR` 再起動後の `query()` 照会（`Unknown` 維持、無条件再投入なし）: **PASS**
- 容量不足時（`DeliveryError::CapacityExceeded`）の新規受付抑制: **PASS**

## 3. R4 性能・連続稼働実測

`cargo test --offline --features mla-tmpfs-core --test rev2_real_linux_e2e -- --nocapture`:

- **10,000 フレーム連続配送**（実 LangP + `DeliveryCore` + 実 MLA tmpfs）:
  - 所要時間: `269.82 ms`
  - `pending_bytes`: `0` / 残存 `Record`: `0` / 残存 MLA 割当: `0`
  - プロセス `VmRSS`: `4,912 kB` / `VmHWM`: `4,912 kB`
- **実 CLEAR UDS 累積永続追記 200 回**（`fsync` + `dir fsync` + 全体再圧縮 + Receipt 照合込み）:
  - 所要時間: `78.26 ms`（平均 `0.39 ms/op`）
  - 復元原本 byte 完全一致: **PASS**
- 未承認の容量上限（および 6 GiB 処理用総予算）の正式仕様化は行っていない。

## 4. R5 回帰試験・Release 成果物

- `cargo test --offline --features mla-tmpfs-core --test rev2_real_linux_e2e`: **2 passed / 0 failed**
- `cargo test --offline --features mla-tmpfs-core --lib`: **31 passed / 2 failed**
  - 失敗 2 件は既存ライブテスト（`rev2_mla_http::tests::real_mla_health_endpoint`, `mcp_initialize_without_token_is_unauthorized`）であり、本環境で本番 MLA HTTP サービス `127.0.0.1:18130` が未起動のため `Err(Connect)`。テストの弱体化・削除は行っていない。
- その他全統合テスト（`langp_delivery_rev2`, `rev2_langp_e2e`, `transport_e2e_loop` 等）: **PASS**
- Linux Release ビルド（`target/release/cosm-relay`、`--features mla-tmpfs-core`）: **PASS**（警告ゼロ、1.3 MB）

## 5. 要求・実装・試験対応表（Linux 完成基準）

| 要求 | 実装 | 試験 | 状態 |
|---|---|---|---|
| Rev.2 既存成果維持・旧Task/Worker非再導入 | 既存構成維持 | `git diff` / 全回帰 | PASS |
| CLEAR 実 Linux UDS 接続・サービス資格認証 | `src/rev2_clear_uds.rs` | `real_langp_mla_clear_uds_bidirectional_e2e` | PASS |
| Receipt 厳密照合・`UNKNOWN_COMMIT` 照会分離 | `ClearUdsSink::verify_receipt` / `query` | 同上 | PASS |
| 実 MLA Lang tmpfs 連携（64 MiB） | `src/rev2_mla.rs` (`mla-tmpfs-core`) | 同上 + 10k 連続 | PASS |
| 実 LangP 双方向・原本 byte 完全一致 | `langp_delivery` + `cosm_langp` | 同上 | PASS |
| CLEAR 停止・再起動・容量不足動作 | `ClearLedger` / `DeliveryCore` | 同上 | PASS |
| 10,000 フレーム連続配送・累積追記計測 | `tests/rev2_real_linux_e2e.rs` | 実測値記載 | PASS |
| 本番 MLA HTTP ライブテスト（`:18130`） | `src/rev2_mla_http.rs` | 未起動のため `Err(Connect)` | NOT_RUN（外部サービス未起動） |

## 6. 運用手順（Linux）

- **導入・ビルド**: `cargo build --release --offline --features mla-tmpfs-core`（別途 `COSM-CLEAR` Release バイナリを配置）。
- **起動**:
  1. `COSM-CLEAR` を `init` → `serve --wrap-secret-file <W>` で起動し、`services add` で Relay 用サービス資格を発行。
  2. Relay へ `ClearUdsConfig::from_credential_file(<store>/ipc.sock, <svc_uid>, <svc_cred_file>, ...)` と MLA tmpfs ルート（64 MiB）を指定して起動。
- **停止・復旧**: 停止時は未確定 `pending` 記録と MLA 領域を解放せず保持し、`CLEAR` 再起動後に `sync_generation()` / `query()` で実 Receipt 照合を行って確定分のみ解放する。

## 7. 先送り項目（DEFERRED）・残件

- Windows 実機検証、Windows durable ACK、Linux/Windows 物理電源断試験（指令通り先送り）。
- MLA 本番登録・Verify: 本環境から MLA 登録ツールへ接続不可のため、ADMIN 側登録用に本報告書パスと SHA-256 を最終報告へ記載する。
