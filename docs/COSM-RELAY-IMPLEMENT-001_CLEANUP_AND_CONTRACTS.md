# COSM-RELAY-IMPLEMENT-001 クリーンナップ記録・外部契約対応表（P0-A / P0-B）

- WORK_ID: `COSM-RELAY-IMPLEMENT-001`
- BASE_COMMIT: `786676a6b9b1e25a2d1784f9d68549729d8c6515`
- 設計原本:
  - [`docs/COSM-Relay_基本設計書_Rev3.md`](COSM-Relay_基本設計書_Rev3.md)（`/mnt/thpdoc/Download/` より保全コピー）
  - ※「基本設計書Rev.3.1 / 詳細設計書Rev.3.1」の独立原本ファイルはローカル未配置のため、Rev.3 基本設計書および `COSM-RELAY-IMPLEMENT-001` 指令本文の確定契約を正本整合対象とする。架空の未読文書は作成しない。

## 1. P0-A 削除・選別継承・新設一覧

### 削除（旧実装・監督官構造の撤去、Git 履歴は保持）
| パス | 理由 |
|---|---|
| `src/core/*` | 旧 Task/Worker 実行監督・状態・reducer・journal・approval・RLY1 |
| `src/adapters/*` | 旧 Codex/Photon/Supervisor/HTTP gateway/MCP server 監督アダプタ |
| `src/bin/cosm-relay-observer.rs` | 旧 observer バイナリ |
| `src/runtime.rs`, `src/monitor.rs`, `src/ipc.rs` | 旧 runtime・monitor・RLY1 IPC |
| `src/rev2_mcp.rs`, `src/rev2_clear.rs`, `src/rev2_clear_http.rs`, `src/rev2_clear_uds.rs`, `src/rev2_mla.rs`, `src/rev2_mla_http.rs`, `src/langp_delivery.rs` | 新論理構成（`core`/`gate`/`presence`/`transport`/`staging`/`checkpoint`/`runtime`）へ再抽出するため旧構成を整理 |
| `tests/*`（旧試験 18 ファイル） | 旧 Task/Worker・Supervisor・HTTP・Mock 試験の撤去 |
| `systemd/cosm-relay.service`, `scripts/mcpfs-*` | 旧製品専用の配備・mcpfs スクリプト |

※歴史的資料（`docs/COSM-Relay_Rev2_設計書.md`, 過去 `REPORT*.md`, `RESULT*.json`）および未追跡のユーザー管理ファイル（`AGENTS.md`, `SKILLS.md`, `scratch/*`）は保全し、現行仕様と区別する。

### 選別継承・再構成
| 既存資産 | 継承先 | 選別内容 |
|---|---|---|
| `langp_delivery.rs` | `src/core.rs` | LangP `TOKEN:u8 \| FLAGS:u8 \| LEN:u16be \| PAYLOAD` 検証、原本バイト保持、配送不明時自動再送禁止。**CLEAR 確定待ち本文保持を撤廃** |
| `rev2_mla.rs` | `src/staging.rs` | 実 `LangTmpfsContract` 委譲（`allocate`/`write`/`read`/`free`/`status`）。処理中トランザクション終了後に即解放 |
| `rev2_clear_uds.rs` | `src/checkpoint.rs` | 実 `COSM-CLEAR` (`89ee1e9`) Linux UDS 契約、サービス資格認証＋ゼロ化、`Debug` `<REDACTED>`、**最小進行記録のみ・有界キュー・本文強制保存撤廃** |

## 2. P0-B 外部契約対応表

| 対象 | 固定コミット | 照合済み契約 |
|---|---|---|
| `COSM-Lang` (`cosm_langp`) | `38061db` | wire 形式 `TOKEN:u8 \| FLAGS:u8 \| LEN:u16be \| PAYLOAD`、`F_CONT`/`F_LAST`/`F_ENC`、`encode_phase0_frame`/`decode_phase0_frame`/`fragment_phase0_message`/`reassemble_phase0_fragments`、bootstrap/READ/SYNC/LIVE。**変更なし** |
| `COSM-CLEAR` | `89ee1e9` | Linux UDS `[u32 BE len][payload]`、サービス資格認証（`auth_kind: "service"`）、`append_async`（`PendingTicket`, `durable: false`）、`flush`（`Receipt`, `durable: true`）、`append`（同期）、`receipt` 照会。`CMG DumpResistant` + 96bit 単調カウンタ Nonce。**変更なし** |
| `MLA` (`memlib2ai-core`) | 既存実装 | `LangTmpfsContract`（`allocate`/`write`/`read`/`free`/`detailed_status`）、64 MiB 初期容量、Linux tmpfs。**追加開発なし** |
| `COSM-Relay` | 本コミット | 新規最小構成（`core`, `gate`, `presence`, `transport`, `staging`, `checkpoint`, `runtime`） |
