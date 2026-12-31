# COSM-RELAY-IMPLEMENT-001 完了報告書

- WORK_ID: `COSM-RELAY-IMPLEMENT-001`
- リポジトリ: `elementary-particles-Man/COSM-Relay`
- BASE_COMMIT: `786676a6b9b1e25a2d1784f9d68549729d8c6515`
- P0-A クリーンナップコミット: `a8151cef7f85b86932911c5b91c0c6f6f68e1f63`（`-13,419` 行、旧 Task/Worker/RLY1/監督官コード撤去）
- 外部固定コミット:
  - `COSM-Lang`: `38061db`（無改変）
  - `COSM-CLEAR`: `89ee1e9`（Linux `memfd_secret` + CMG `DumpResistant` + 96bit 単調カウンタ Nonce、無改変）
  - `MLA`: `memlib2ai-core` `LangTmpfsContract`（64 MiB tmpfs、追加開発なし）

## 1. 実装構成（P1〜P6）

| モジュール | 責務 |
|---|---|
| [`src/core.rs`](../src/core.rs) | 決定論的 LangP 配送核。wire 検証のみ、配送/意味受理/実行の分離、CLEAR 待ち本文保持禁止、配送不明時自動再送禁止 |
| [`src/gate.rs`](../src/gate.rs) | 門番（LAN プロファイル、既定 WAN 非公開、CIDR 制御、`SelfDeclared`/`Verified` 分離、WAN ゼロトラスト拡張境界） |
| [`src/presence.rs`](../src/presence.rs) | 揮発性人数把握（主体数/接続数分離、切断時即解放）・呼称優先順位（本人希望 > 人間側表示 > 暫定 ID）・重複通知（強制改名/接続拒否なし） |
| [`src/staging.rs`](../src/staging.rs) | MLA `LangTmpfsContract` 接続（処理中トランザクションのみ保持、配送後即解放） |
| [`src/checkpoint.rs`](../src/checkpoint.rs) | `COSM-CLEAR` (`89ee1e9`) Linux UDS 最小進行記録（本文・資格・呼称の強制永続化なし、サービス資格のみ、`Debug` `<REDACTED>`、有界キュー、`PendingTicket` は非確定、停止/満杯でも通信継続） |
| [`src/transport.rs`](../src/transport.rs) | 実 MCP JSON-RPC 2.0 / LangP 双方向 TCP トランスポート（タイムアウト分離） |
| [`src/runtime.rs`](../src/runtime.rs) | 統合ランタイム・再接続認識照合支援（`reconcile`、自動再送・巻き戻し禁止） |
| [`src/main.rs`](../src/main.rs) | 新規最小 CLI（`serve --listen --allow-cidr`, `--help`, `version`） |

## 2. 受入試験結果（P7: T01〜T10）

実行: `cargo test --offline --features mla-tmpfs-core --test rev3_1_acceptance -- --nocapture`

| 試験 | 内容 | 結果 |
|---|---|---|
| T01 | 実 MCP・LangP 断片化フレーム双方向配送・受信側原本 byte 完全一致 | **PASS** |
| T02 | 複数主体・複数宛先の独立配送・誤配送防止 | **PASS** |
| T03 | 門番（LAN/loopback 許可、WAN `8.8.8.8` 拒否、カスタム CIDR、`SelfDeclared`/`Verified` 区別） | **PASS** |
| T04 | 人数把握（主体数 vs 接続数、切断即解放）、呼称優先順位、重複通知（強制改名/接続拒否なし） | **PASS** |
| T05 | 遅い宛先のタイムアウト分離（`Unknown`、自動再送なし、別宛先即時到達） | **PASS** |
| T06 | 実 MLA `/dev/shm` tmpfs（64 MiB）確保・配送後即解放（`allocation_count=0`, `used_bytes=0`） | **PASS** |
| T07 | 実 CLEAR (`89ee1e9`) UDS 最小進行記録（本文・資格非含、`PendingAsync` 非確定）、CLEAR 停止中の通信継続 | **PASS** |
| T08 | 再接続認識照合（`reconcile`、`auto_resend=false`） | **PASS** |
| T09 | 10,000 フレーム連続配送（`1,028 B` × 10,000）: `273.21 ms` (**`36,601.8 frames/s`**), `in_flight=0`, `mla_allocs=0`, **`VmRSS=4,136 kB` / `VmHWM=4,136 kB`** | **PASS** |
| T10 | 資格情報 `Debug` 非露出（`<REDACTED>`）、旧 Task/Worker 製品経路の不在確認 | **PASS** |

- 合計: **4 passed / 0 failed**（`0.28s`）
- Linux Release ビルド（`target/release/cosm-relay`, `--features mla-tmpfs-core`）: **PASS**（**429 KB**、旧 1.3 MB から大幅軽量化）

## 3. 未成立事項・今回の完成条件外

- **設計正本（配置・SHA-256 照合済み）**:
  - `docs/COSM-Relay_基本設計書_Rev3.1.md`（SHA-256 `a8902cd0a44335836904c55f4df973dec36b83a88c5e5480c053ed832fd25fe6`）
  - `docs/COSM-Relay_詳細設計書_Rev3.1.md`（SHA-256 `4d35b04b5e9fdaf93e2a119b63e021c0e598b99f8154a0ff769698416063ea49`）
- **正本追補反映済み**:
  - `--profile wan` 起動拒否（LAN への自動降格なし、exit 2）
  - `PresenceRegistry::sanitize_display` による呼称制御文字エスケープ
  - `PresenceSnapshot::verified_subject_count` による認証済み主体数と自己申告主体数の分離
- **今回の完成条件外（後続）**: WAN ゼロトラスト製品実装、Windows ネイティブ対応、CLEAR 追加開発、SSD 内部ライトバッファ制御、物理電源断試験。
- **MLA 登録・Verify**: 環境内接続不可のため ADMIN 側登録用に報告書・設計資料パスと SHA-256 を添付する。
