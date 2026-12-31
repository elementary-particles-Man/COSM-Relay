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
