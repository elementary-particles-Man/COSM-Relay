# COSM-RELAY-REV2-CODE-AUDIT-001 技術報告書

## 1. 概要

| 項目 | 内容 |
|---|---|
| WORK_ID | `COSM-RELAY-REV2-CODE-AUDIT-001` |
| リポジトリ | `COSM-Relay` |
| ブランチ | `cosm-relay-next-001a` |
| ベースコミット | `45cf4dbfc1dc581cb389c639043045677e7bead4` |
| 是正コミット | `effa36afb64fec51f8075dab36202d908bbe0879`（Origin HEAD一致） |
| 連携リポジトリ | `MemLib2AI` |
| 連携ブランチ | `work/mla-contract-003-port` |
| 連携コミット | `e56db9e7eff939757b89ad863ca6eb0be0aefe62`（Origin HEAD一致） |
| 設計変更 | なし（現行設計を維持） |

## 2. MLA側接続確認

- 結果: PASS
- `MLA-LANG-TMPFS-001 Rev.1` との実機統合試験成功
- 初期容量: 64 MiB = 67,108,864 bytes 維持
- Relay独自領域管理: なし
- MLA側追加実装要求: なし

## 3. 是正対象7ファイルと変更概要

### 3.1 `src/langp_delivery.rs`（`tests/langp_delivery_rev2.rs` 含む）

- `clear_ack` 確定時に `Record` とフレーム実体を即座に解放
- `checked_add` オーバーフロー保護
- `pending_bytes()` / `recorded_count()` 公開
- 10,000フレーム連続配送テスト追加

### 3.2 `src/rev2_mla.rs`（`Cargo.toml` / `Cargo.lock` 含む）

- 独自領域管理（`MemoryMlaRegion`）を廃止
- `LangTmpfsPort` + `MlaTmpfsRegion`（`allocate` / `write` / `read` / `free` / `status` 委譲）へ置換
- `mla-tmpfs-core` feature で `memlib2ai_core::lang_tmpfs::LangTmpfs` へ直結

### 3.3 `src/rev2_mla_http.rs`

- `status_line`・ヘッダ読取りの EOF 無限ループ修正
- HTTP 200 本文の JSON-RPC 2.0 検証追加
  - `error` → `JsonRpc(code)`
  - `result` 欠落・非JSON → `Protocol`
- モックテスト4件追加

### 3.4 `src/rev2_clear.rs`

- `Unknown` 時の無条件再投入（`submit`）を禁止
- `ClearSink::query()` 照会経路へ分離
- `Failed` のみ `submit` 再試行可

### 3.5 `src/rev2_clear_http.rs`

- 製品デフォルト（`ClearHttpSink::new`）では未承認 `core-dbd` 接続を fail-closed（`ClearAck::Failed`）で遮断
- 裸の HTTP 200 確定判定を廃止
- EOF検知付き本文読取りと `parse_clear_commit_response`（`status: confirmed/committed` + `seq` 一致 + 非空 `receipt_id` 必須）を実装

### 3.6 `src/rev2_mcp.rs`

- `records().last()` 誤参照を `seq` 厳密検索へ修正
- `DeliveryState` 全バリアント明示 match
- `correlation_id` / `delivery_state` / `record_state` 整合
- `clear_ack` は非空 `evidence_id`（または `receipt_id`）かつ `clear_state == "confirmed"` を必須化
- 欠落時は `ERR_CLEAR_EVIDENCE_REQUIRED (-32004)` で拒否

### 3.7 `src/ipc.rs`

- 非Unix（Windows）向けの `ErrorKind::Unsupported` スタブを、ループバックTCP + エンドポイントファイル（`127.0.0.1:<port>`）による双方向IPC実装へ置換
- `unsafe` なし
- `Drop` 時ファイル削除・stale検知付き

## 4. 実行済み検証結果

| 検証 | 結果 |
|---|---|
| `cargo test --lib` | `32 passed; 0 failed; 0 ignored` (0.15s) |
| `cargo test --test langp_delivery_rev2 --test rev2_langp_e2e` | `3 passed; 0 failed`（`langp_delivery_rev2`: 1, `rev2_langp_e2e`: 2） |
| `cargo test --features mla-tmpfs-core --lib rev2_mla` | `11 passed; 0 failed`（実機Linux `tmpfs` 上の `real_mla_lang_tmpfs_integration` を含む） |
| `cargo test --no-fail-fast` | `64 passed; 0 failed; 0 ignored` |
| `cargo check --target x86_64-pc-windows-gnu` | PASS (7.63s) |
| `cargo build --release` | PASS (14.94s) |

### 4.1 10,000フレーム連続配送実メモリ測定

- テスト: release テストバイナリ `sustained_delivery_releases_memory_and_matches_counter`
- `exit_code = 0`
- 最大RSS（`ru_maxrss`）: `10896 KiB`
- `pending_bytes = 0`
- 残存 `Record = 0`
- `recorded_count = 10000`

## 5. 境界・残項目

- 本報告書の `http://127.0.0.1:18130` 本番MLA登録は ADMIN 側で実施予定（当方実行時は Bearer トークン未指定のため `401`）。
- Windows 実装はループバックTCP + エンドポイントファイル方式であり、Named Pipe ACL や実Windows実機実行テストは未実施（`x86_64-pc-windows-gnu` クロスチェックのみ完了）。
- CLEAR 本体は未完成のため、承認済み契約準拠の単体試験まで完了。
