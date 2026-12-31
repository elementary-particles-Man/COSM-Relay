# COSM-RELAY-IMPLEMENT-003 完了報告書

- **WORK_ID**: `COSM-RELAY-IMPLEMENT-003`
- **対象リポジトリ**: `elementary-particles-Man/COSM-Relay`
- **BASE_COMMIT**: `bef9bc00b8ee0ac13d648fb339a07da8ca752b68`
- **設計正本**:
  - `docs/COSM-Relay_基本設計書_Rev3.1.md` (SHA-256: `a8902cd0a44335836904c55f4df973dec36b83a88c5e5480c053ed832fd25fe6`)
  - `docs/COSM-Relay_詳細設計書_Rev3.1.md` (SHA-256: `4d35b04b5e9fdaf93e2a119b63e021c0e598b99f8154a0ff769698416063ea49`)
- **依存参照 (無改変)**:
  - `COSM-CLEAR`: `89ee1e9e4a48b2d2beaa21eddae21e0496791137` (`target/release/clear`)
  - `COSM-Lang`: `38061db` (`cosm-langp`)
  - `MemLib2AI`: `memlib2ai-core` (`LangTmpfs`, `/dev/shm` tmpfs)
- **環境**: Debian Linux `7.3.4+deb13-amd64`, `rustc 1.95.0`, `/dev/shm` (tmpfs 64 GiB)

---

## 1. 実装・是正内容 (§1〜§6)

| 項目 | 対象ファイル | 内容 |
|---|---|---|
| **§1 CLEAR非同期処理の完全分離** | `src/checkpoint.rs` | `ClearCheckpointWorker` のキューロック (`Mutex<VecDeque<QueuedMarker>>` + `Condvar`) を enqueue/dequeue 時のみ保持し、`client.send_one(item)` の外部 UDS I/O は完全アンロック実行へ分離。`CheckpointStats` (`queued`, `accepted_async`, `dropped`, `unknown`, `unavailable`) を保持・公開。起動ごとの `boot_prefix` (`{base}-{pid}-{nanos:x}`) を導入し再起動時の `operation_id` 再利用を防止。応答読込上限 `MAX_CLEAR_RESP_BYTES = 64 KiB` を設定。 |
| **§1 `PendingTicket.target` 照合** | `COSM-CLEAR 89ee1e9` 照合 | `COSM-CLEAR` `src/lib.rs:120` の `CanonicalId::hex()` が `hex_encode(&self.name)`（名前バイト列のみ小文字hex）であり、`src/coalesce.rs:379,449` で `target: id.hex()` を格納することを確認。Relay側の `hex_encode(item.dest_log.as_bytes())` と完全一致。CLEAR本体は無改変。 |
| **§2 接続・経路管理** | `src/transport.rs` | `RouteEntry { addr, owner_session, is_static }` を導入。管理者設定 `--route` を静的経路として保護し、動的登録経路を所有セッションへ紐付け。`SessionGuard::drop` 時に当該セッション所有の動的経路を解放。他セッション所有経路および静的経路の同名上書きを `route_conflict` で拒否。動的転送先 IP に `gate.allow_peer()` を適用し、WAN IP を `route_gate_denied` で拒否。 |
| **§3 ニックネーム通知** | `src/transport.rs` | 揮発性メールボックス (`mailboxes: Arc<Mutex<BTreeMap<String, Vec<PresenceNotification>>>>`) と `relay/poll_notices` RPC を追加。呼称重複時に登録要求元だけでなく関係主体全員分の通知を各自のメールボックスへ配送。本人指定優先・強制改名禁止・接続拒否禁止を維持。 |
| **§4 製品経路の一本化** | `src/transport.rs`, `src/runtime.rs` | `relay/deliver` で `DeliveryKernel::deliver_once` を使用するよう統一。再接続認識照合 RPC `relay/sync` を製品経路へ接続し、`peer_known_seq`, `relay_remembered_seq`, `suggested_resume_seq`, `auto_resend: false` を返すように実装。`RelayRuntime::reconcile` を不変参照化。 |
| **§5 応答上限・clippy整理** | `src/transport.rs`, `src/runtime.rs` | `send_frame_tcp` の応答読込を `.take(MAX_LINE_BYTES as u64)` で制限。`RelayFrameRequest<'a>` 導入により `clippy::too_many_arguments` 解消、`decode_b64` のエラー型変更 (`&'static str`) により `clippy::result_unit_err` 解消、`let_and_return` も解消。 |
| **§6 MLA接続** | `src/runtime.rs`, `src/transport.rs` | `tx_id` に `boot_epoch` (`tx-{boot_epoch:x}-{tx_counter}`) を付与し再起動時の残存領域・トランザクションID衝突を防止。`relay/status` で `mla.capacity_bytes / used_bytes / allocation_count / is_tmpfs` と `checkpoint` 統計を公開。配送済み本文を CLEAR 待ちで保持しない構成を維持。 |
| **テスト更新** | `tests/rev3_1_acceptance.rs` | `RelayFrameRequest` 構造体へ追従。 |

---

## 2. 検証結果 (§7)

### 2.1 `clippy` / 回帰試験 / Releaseビルド

- `cargo clippy --offline --features mla-tmpfs-core --lib --bins -- -D warnings`: **PASS** (`cosm-relay` 警告ゼロ; 外部依存 `memlib2ai-core` の既存警告2件は無改変)
- `cargo test --offline --features mla-tmpfs-core -- --nocapture`: **PASS** (`rev3_1_acceptance` 5/5 PASS)
  - `r06_deterministic_log_name_avoids_ambiguity_and_truncation` ... ok
  - `t03_t04_gate_presence_verified_count_and_escape` ... ok
  - `t05_slow_destination_isolation_and_no_auto_resend` ... ok
  - `t01_t06_t07_t08_real_tcp_langp_mla_clear_worker_e2e` ... ok (実 `COSM-CLEAR` `89ee1e9` UDS + 実 `/dev/shm` `LangTmpfs` + 実 TCP `cosm-langp`)
  - `t09_unit_10k_frames_constant_memory` ... ok (`elapsed_ms=382.29`, `rate=26158.2/s`)
- `cargo build --release --offline --features mla-tmpfs-core`: **PASS** (`target/release/cosm-relay`)

### 2.2 実 Release バイナリ E2E 検証

対象: `target/release/cosm-relay serve` + 実 `/dev/shm` MLA tmpfs (64 MiB) + **無応答ブラックホール CLEAR UDS ソケット**（接続受理後に永久無応答）+ 複数実 TCP ピア受信器。

| 検証項目 | 結果 |
|---|---|
| WAN 動的転送先拒否 (`8.8.8.8:9999`) | **PASS** (`route_gate_denied`) |
| 静的経路 (`static-peer`) の同名上書き拒否 | **PASS** (`route_conflict`) |
| 呼称重複通知の双方到達 (`alice` / `bob` の `relay/poll_notices`) | **PASS** (双方 1 件ずつ受信) |
| 他セッション所有の動的経路同名上書き拒否 | **PASS** (`route_conflict`) |
| 所有セッション切断時の動的経路解放 | **PASS** (切断後 `routes=2`, 宛先送信 `unknown_destination`) |
| CLEAR 無応答中の 4 宛先同時配送 (4×50 = 200 フレーム, 1 KB) | **PASS** (200/200 byte完全一致, `0.042s`, `4758.1/s`, `p50=0.758ms`, `p95=1.220ms`, `max=1.967ms`) |
| 再接続認識照合 (`relay/sync`) | **PASS** (`auto_resend: false`, `peer_known_seq: 10`, `relay_remembered_seq: 201`, `suggested_resume_seq: 11`) |
| 資源解放・メモリ | **PASS** (`mla.allocation_count=0`, `mla.used_bytes=0`, `mla.is_tmpfs=true`, `in_flight_bytes=0`, `VmRSS=2972 kB`, `VmHWM=2972 kB`, `checkpoint.queued=199`, `dropped=0`) |

---

## 3. 対象外・残存事項

- **CLEAR本体変更 / CSE-Guard変更 / WANゼロトラスト製品実装 / Windowsネイティブ実装**: 本指令の禁止・対象外として未実施。
- **公式 MCP stdio/SSE トランスポートとの完全統合**: 既存 JSON-RPC/TCP アダプタと `cosm-langp` フレーム検証による実 TCP 配送は成立済み。外部公式 MCP クライアントとの直接接続は別途契約確認・接続層整備として区別して記載する。
- **MLA 登録**: 本セッション環境に MLA 登録ツールが接続されていないため、ADMIN 側登録用の原本パス・SHA-256 を最終報告に提示する。
- **未追跡のユーザー管理ファイル**: `AGENTS.md`, `SKILLS.md`, `scratch/*` は無改変・未コミットで保全。


---

## 4. 統合追補（LAN共有最優先・JSON設定ファイル集約）

- **標準ネットワーク既定値**:
  - 待受アドレス: `0.0.0.0`（ループバック限定を既定値としない）
  - MCP 標準ポート: `18100` (`http://0.0.0.0:18100/mcp`)
  - MLA 標準ポート: `18000` (`http://0.0.0.0:18000`)
  - 標準プロファイル: `lan`
- **追加・更新ファイル**:
  - `config/cosm-relay.json`: 同梱の標準 JSON 設定ファイル
  - `src/config.rs`: `RelayConfig` 読込・厳格検証（`#[serde(deny_unknown_fields)]`、平文資格情報キー拒否、不正設定 `exit 2`、自動降格なし）
  - `src/lib.rs`, `src/main.rs`: `--config <PATH>` 対応、CLI 個別上書き対応、ポート競合時 `exit 1`（別ポート自動変更なし）
  - `README.md`, `docs/COSM-Relay_基本設計書_Rev3.1.md`, `docs/COSM-Relay_詳細設計書_Rev3.1.md`: 方針・設定項目・変更手順を統一反映
- **追補ビルド・検証**:
  - `cargo clippy --offline --features mla-tmpfs-core --lib --bins -- -D warnings`: **PASS** (`cosm-relay` 警告ゼロ)
  - `cargo test --offline --features mla-tmpfs-core`: **PASS** (5/5)
  - `cargo build --release --offline --features mla-tmpfs-core`: **PASS**
  - 実 Release バイナリ検証（再コンパイルなし）:
    - `PASS[default-lan-bind]`: 同梱 `config/cosm-relay.json` で `0.0.0.0:18100` 待受、`192.168.234.7:18100` 到達・`relay/status` 応答確認 (`mla.is_tmpfs=true`)
    - `PASS[port-conflict]`: ポート競合時に `exit=1` 明示エラー（別ポート自動変更なし）
    - `PASS[json-hot-config+lan-deliver]`: JSON 編集のみで `listen_port` / `mcp.url` / `static_routes` 変更 → `192.168.234.7:54161 -> 192.168.234.7:40177` byte 完全一致配送
    - `PASS[reject-plaintext-secret]`: `clear.secret` 混入 JSON を `exit=2` で拒否
    - `PASS[reject-bad-profile]`: `"profile": "wan"` を `exit=2` で拒否（`lan` 自動降格なし）
    - `PASS[reject-partial-clear]`: CLEAR 設定の片欠けを `exit=2` で拒否
- **実環境制約の明示**:
  - 非ループバック LAN IP (`192.168.234.7`) 経由の待受・配送は確認済み。**物理的に別の第2 LAN端末**からの接続確認は本セッションが単一ホスト環境のため未実施。
  - MLA / CLEAR 本体の既存設定は無改変。


---

## 5. 本体実装継続（Streamable HTTP MCP サーバ完成）

- **BASE_COMMIT**: `e4516588dd8746ff4f92374ca093ff5dc9a79f4d`
- **追加・更新ファイル**:
  - `src/mcp_http.rs`: MCP `2025-03-26` Streamable HTTP サーバ（`initialize` / `notifications/initialized` / `ping` / `tools/list` / `tools/call` / `DELETE` / `OPTIONS` / `GET -> 405`）。ヘッダ上限 16 KiB、本文上限 128 KiB、`Mcp-Session-Id` 管理、`mcp.endpoint` 厳密照合（不一致は `404`）。
  - `src/transport.rs`: `RelaySharedState` と `dispatch_relay_method` を抽出し、Streamable HTTP MCP `tools/call` と既存 TCP JSON-RPC 2.0 を単一経路へ完全一本化。同一ポート (`0.0.0.0:18100`) 上で先頭バイト peek により HTTP / TCP を自動判別。
  - `src/lib.rs`, `src/main.rs`: `mcp_http` 公開、`mcp.endpoint` / `mcp_public_url` 配線、起動ログで実使用設定と案内・表示用設定 (`info-only`) を明示区別。
  - `README.md`: Streamable HTTP MCP 構成および実使用/案内用の区別を明記。
- **実使用設定と案内・表示用設定の区別**:
  - **実動作反映**: `listen_addr`, `listen_port`, `mcp.endpoint`（HTTP ルーティング厳密照合）, `mla.root`, `mla.capacity_bytes`（`LangTmpfs` 契約）, `clear.*`, `allow_cidrs`, `static_routes`, `limits.*`, `forward_timeout_ms`。
  - **案内・表示用 (`info-only`)**: `mcp.url`（外部案内用 URL）, `mla.url`（MLA HTTP 参照案内 URL。Relay 本体は `LangTmpfs` 契約を使用し HTTP と混同しない）。
- **ビルド・検証結果**:
  - `cargo clippy --offline --features mla-tmpfs-core --lib --bins -- -D warnings`: **PASS** (`cosm-relay` 警告ゼロ)
  - `cargo test --offline --features mla-tmpfs-core`: **PASS** (`rev3_1_acceptance` 5/5)
  - `cargo build --release --offline --features mla-tmpfs-core`: **PASS**
  - **実 Streamable HTTP MCP クライアント E2E（Release バイナリ、`192.168.234.7:18100`）**:
    - `PASS[mcp-http-methods]`: `OPTIONS=204`, `GET=405`, `/wrong-endpoint=404`
    - `PASS[mcp-initialize]`: `protocolVersion="2025-03-26"`, `Mcp-Session-Id` 発行, `notifications/initialized=202`
    - `PASS[mcp-tools-list]`: `['relay_deliver', 'relay_nickname', 'relay_poll_notices', 'relay_register', 'relay_status', 'relay_sync']`
    - `PASS[mcp-nickname-notices]`: `alice=1`, `bob=1`（双方到達）
    - `PASS[mcp-tools-call-deliver]`: `bob` の実 TCP ピア受信器で LangP フレーム byte 完全一致
    - `PASS[mcp-sync]`: `auto_resend=false`, `relay_remembered_seq=2`, `suggested_resume_seq=1`
    - `PASS[mcp-status]`: `routes=2`, `mla.is_tmpfs=true`, `mla.allocation_count=0`, `used_bytes=0`, `mcp_endpoint="/mcp"`
    - `PASS[tcp-coexistence]`: 同一ポート `18100` で既存 TCP JSON-RPC 2.0 互換動作
    - `PASS[mcp-delete-cleanup]`: `DELETE /mcp` で `alice` の動的経路を即解放 (`routes=1`)
    - `PASS[json-endpoint-live]`: JSON 編集のみ（再コンパイルなし）で `mcp.endpoint="/custom-mcp"` → `/mcp=404`, `/custom-mcp=200`
- **後続運用確認・対象外**:
  - 物理的に別の第2 LAN 端末からの接続確認は後続の運用確認（今回の完了阻害要因ではない）。
  - CLEAR / MLA / CSE-Guard 本体は無改変。
