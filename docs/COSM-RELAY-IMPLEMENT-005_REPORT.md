# COSM-RELAY-IMPLEMENT-005 完了報告書

- **WORK_ID**: `COSM-RELAY-IMPLEMENT-005`
- **要求元**: BRG-ECO開発総括GPT (`BRG-ECO-RELAY-REQ-001`)
- **対象リポジトリ**: `elementary-particles-Man/COSM-Relay`
- **実行基準コミット**: `cf516be15d08747e2e29cd07e0920a72a8764822`（`IMPLEMENT-004` 完了済み成果を保全、`IMPLEMENT-003` 終端 `c976bef` 含む）
- **無改変保全**: 既存の `relay_register`・TCP配送経路・Presence管理・MLA作業領域・CLEAR進行記録・本番MLA・本番Cloudflare Quick Tunnel、およびユーザー管理ファイル (`AGENTS.md`, `SKILLS.md`, `scratch/*`)

---

## 1. 実装内容（独立モジュール `src/service_directory.rs`）

- **揮発性・有界サービス所在台帳**:
  - 管理キー: `(service_id, scope)`（`lan_direct` / `public_https` を分離管理し、同一サービスの LAN 直接 URL と公開 HTTPS URL の状態・世代を混同しない）。
  - 独自永続 DB・CLEAR への所在履歴保存なし。Relay 再起動時は旧所在を有効と見なさず、許可された登録元からの再登録を必須化。
  - `Registered` と `Reachable` を厳密に分離（`reachability: "unverified"` を明示）。`unregistered` / `registered` / `expired` / `revoked` を区別。
- **MCP 公開ツール追加（既存 `/mcp` へ追加、既存6ツールは維持）**:
  - `relay_service_register`
  - `relay_service_update`
  - `relay_service_resolve`
  - `relay_service_list`
  - `relay_service_changes`（`since_generation` 以降の有界差分取得）
- **権限・資格・URL保護**:
  - JSON 設定の `service_directory.services.<id>.credential_files.<principal>` から別ファイル読込。定時間比較（`constant_time_eq`）。
  - 平文資格情報は JSON・レスポンス・ログ・`Debug` (`<REDACTED>`) に一切出力しない。
  - ユーザー情報埋め込み URL（`@`）、秘密値クエリ（`token`, `bearer`, `secret`, `password`, `api_key` 等）、`public_https` での `http://` を拒否。
- **世代・起動世代・冪等性・原子性**:
  - `(boot_generation, source_generation)` 辞書式順序で厳密比較し、旧世代・旧起動世代の遅延到着を `stale_generation` で拒否。
  - 同一世代・同一内容は冪等受理 (`idempotent: true`)、同一世代・内容不一致は `generation_conflict` で拒否。
  - `Mutex` 下で比較・更新を原子的に実行。
- **ADMIN設計確定通知の文書反映**:
  - `docs/COSM-Relay_基本設計書_Rev3.1.md` / `docs/COSM-Relay_詳細設計書_Rev3.1.md` へ、恒久性善説・独立「関所」ゼロトラスト境界・`u64` LAN 識別子・重複セキュリティ機構禁止を反映。

---

## 2. 検証結果（BRG-ECO-RELAY-REQ-001 T01〜T12）

### 2.1 静的検査・回帰試験・Release ビルド

- `cargo clippy --offline --features mla-tmpfs-core --lib --bins -- -D warnings`: **PASS** (`cosm-relay` 警告ゼロ)
- `cargo test --offline --features mla-tmpfs-core`: **PASS** (`rev3_1_acceptance` 5/5)
- `cargo build --release --offline --features mla-tmpfs-core`: **PASS**

### 2.2 実 Release バイナリ E2E 検証（隔離模擬サービス、`192.168.234.7`）

| 試験 | 内容 | 結果 |
|---|---|---|
| **T01** | `MLA` の `public_https` / `lan_direct` 分離登録・`unregistered` / `registered` 区別・`reachability: "unverified"` | **PASS** |
| **T02** | `relay_service_update` 単調世代更新・`relay_service_changes` 差分取得 | **PASS** |
| **T03** | 旧 `source_generation` および旧 `boot_generation` の遅延到着拒否 (`stale_generation`) | **PASS** |
| **T04** | 同一世代・同一内容の冪等受理 (`idempotent: true`)・内容不一致拒否 (`generation_conflict`) | **PASS** |
| **T05** | 未許可主体 (`unauthorized_principal`)・誤資格 (`invalid_credential`) 拒否 | **PASS** |
| **T06** | userinfo URL・秘密クエリ URL・`public_https` 非HTTPS 拒否 | **PASS** |
| **T07** | 8 並列スレッド同時更新の原子性（`source_generation=17` へ収束） | **PASS** |
| **T08** | TTL 期限切れ (`ttl_secs=1`) の `status: "expired"` 識別 | **PASS** |
| **T09** | Relay 再起動後の旧所在消失 (`unregistered`)・再登録要件 | **PASS** |
| **T10** | JSON 編集のみ（再コンパイルなし）で新規サービス `CUSTOM_MCP` 追加・サービス間資格分離 | **PASS** |
| **T11** | 解決済み模擬 `MLA` URL への実 MCP `initialize` / `tools/list` 成立 | **PASS** |
| **T12** | 資格情報の全レスポンス・stderr ログ非露出、および既存ツール (`relay_status` 等) 回帰なし | **PASS** |

---

## 3. 残存・後続事項

- **MLA 登録**: 本セッション環境に MLA 登録ツールが接続されていないため、ADMIN 登録用の原本パス・SHA-256 を最終報告へ提示する。
- **後続工程**: BRG-ECO Chrome アドオンとの結合試験、独立「関所」の実装、実本番 Quick Tunnel からの登録運用連携（本番 MLA・Quick Tunnel は無改変・無停止）。


---

## 4. 最終追補（BRG-ECO 接続契約確定・引渡し）

- **BASE_COMMIT**: `123b7a90a6901000dce6fb5e42f3c6ed03c48911`
- **API 契約書（実 Release バイナリ採取値と完全一致）**:
  - パス: `docs/BRG-ECO_SERVICE_DIRECTORY_API_CONTRACT.md`
  - SHA-256: `7d1fc044dcf06f31e09848bf19c65b4aeb7be4fd5550b3094b39a4ba881ace41`
- **追補実装内容 (`src/service_directory.rs`, `src/mcp_http.rs`)**:
  - 起動ごとに一意な `relay_instance_id` (`relay-{pid}-{nanos:x}`) を生成し、`register` / `update` / `resolve` / `list` / `changes` の全正常応答へ付与。
  - `register` / `update` に `expected_relay_instance_id` を追加し、Relay 再起動後の旧インスタンス向け遅延通知を `relay_instance_mismatch` で拒否。
  - `changes` に `relay_instance_id`, `current_relay_generation`, `oldest_available_base_generation`, `full_resync_required`, `resync_reason` を追加。`instance_mismatch` / `generation_evicted` / `future_generation` を空差分として扱わず全件再取得を明示要求。
  - `list` は単一 `Mutex` ロック内で同一スナップショットを取得。
  - 同一世代の冪等再送で TTL を延長しないことを保証。
  - URL 検証を厳格化し、初期契約で不要な query (`?`) と fragment (`#`) および userinfo (`@`) を拒否 (`url_query_forbidden` / `url_fragment_forbidden` / `url_userinfo_forbidden`)。
- **追補検証結果（Release 実バイナリ、`192.168.234.7`）**:
  - `cargo clippy --offline --features mla-tmpfs-core --lib --bins -- -D warnings`: **PASS** (`cosm-relay` 警告ゼロ)
  - `cargo test --offline --features mla-tmpfs-core`: **PASS** (`rev3_1_acceptance` 5/5)
  - `cargo build --release --offline --features mla-tmpfs-core`: **PASS**
  - `PASS[idempotent-no-ttl-extend]`: 冪等再送時に `expires_at_unix_ms` 不変
  - `PASS[same-url-ttl-extend]`: URL 不変でも `source_generation=2` 更新で `expires_at_unix_ms` 延長
  - `PASS[url-query-fragment-reject]`: query / fragment URL 拒否
  - `PASS[changes-bounds]`: `max_changes=3` で保持内3件・範囲外 `generation_evicted`・未来世代 `future_generation` すべて `full_resync_required: true`
  - `PASS[relay-restart-instance]`: 再起動前後で `relay_instance_id` 変更 (`relay-1093732-18f66e449c5a9ece` != `relay-1093750-18f66e44a47dea11`)、`changes` と `register` 双方で不一致検知
- **T01〜T12 要求元定義・実施試験対応表**:
  - `T01`: 登録・照会・`Registered != Reachable` (`reachability: "unverified"`) / **PASS**
  - `T02`: 単調更新・差分取得 (`changes`) / **PASS**
  - `T03`: 旧 `source_generation` / 旧 `boot_generation` 遅延到着拒否 / **PASS**
  - `T04`: 同一世代冪等受理（TTL非延長）・競合拒否 / **PASS**
  - `T05`: 未許可主体・誤資格拒否 / **PASS**
  - `T06`: userinfo・query・fragment・非HTTPS `public_https` 拒否 / **PASS**
  - `T07`: 8並列同時更新の原子性 / **PASS**
  - `T08`: TTL失効 (`expired`)・照会時判定契約 / **PASS**
  - `T09`: Relay 再起動後の `relay_instance_id` 変更・`unregistered`・再登録要件 / **PASS**
  - `T10`: JSON 編集による新規サービス追加（再コンパイルなし） / **PASS**
  - `T11`: 解決済み模擬 URL への実 MCP `initialize` / `tools/list` 成立 / **PASS**
  - `T12`: 資格情報非露出・既存機能回帰なし / **PASS**


---

## 5. 最終統合追補（Health正式仕様・`CARGO_PKG_VERSION`・`expected_relay_instance_id`必須化）

- **BASE_COMMIT**: `c5facf2f3fae564512b4ea9469c3a05cd327e911`
- **主な反映**:
  - `GET`/`HEAD /health` および `/healthz` を正式仕様として維持。バージョンは `env!("CARGO_PKG_VERSION")`（`initialize` 応答含む）。
  - LangP 仕様情報は `cosm_langp` 正本定数（`FRAME_HEADER_LEN`, `F_CONT`, `F_LAST`, `F_ENC`）を直接参照。正本未提供の仕様公開機構は Lang 開発側への後続要求とし、Relay 独自管理機構は作成しない。
  - Health 応答に `"reachability_note": "liveness_and_spec_only"` を明示（外部サービスの到達性保証ではない）。
  - `relay_service_register` / `relay_service_update` で `expected_relay_instance_id` を必須化（欠落・空文字時は `missing_expected_relay_instance_id`、不一致時は `relay_instance_mismatch`）。
  - `README.md` および `docs/BRG-ECO_SERVICE_DIRECTORY_API_CONTRACT.md` に Health 仕様と必須化契約を反映。
- **検証結果（Release 実バイナリ、`service_directory.enabled=true`）**:
  - `cargo clippy --offline --features mla-tmpfs-core --lib --bins -- -D warnings`: **PASS**
  - `cargo test --offline --features mla-tmpfs-core`: **PASS** (5/5)
  - `cargo build --release --offline --features mla-tmpfs-core`: **PASS**
  - `PASS[health-enabled]`: `service_directory_enabled=true`, `version="0.2.0"`, `reachability_note="liveness_and_spec_only"`
  - `PASS[missing-expected-instance]`: `missing_expected_relay_instance_id`
  - `PASS[mismatch-expected-instance]`: `relay_instance_mismatch`
  - `PASS[full-cycle-enabled]`: 必須 `expected_relay_instance_id` 付きで `register`/`update`/`changes` 全成立
