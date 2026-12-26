# COSM-RELAY-IMPLEMENT-REV2-001 実装報告

- 設計書: `docs/COSM-Relay_Rev2_設計書.md`（SHA-256 `3bafb6b8280dd7925d6de8b08c385de45cd40948b49556470c0b9372fb3ee1de`、MLA `COSM-Relay_Rev2_Design`）
- 基準コミット: `1d0756e3515adbec20e498c50131afb3d7cb780f`（`rev1/` 別ワークスペース。エラー分類のみ参照し、async 依存は本線に持ち込まない）

## 実装済み

| 工程 | 内容 | 証跡 |
|---|---|---|
| P0 | LangP 現行実装との照合（`cosm_langp` 20 tests PASS）。未確定事項は独立工程を保留 | `cargo test --offline --manifest-path ../COSM-Lang/Cargo.toml -p cosm_langp` |
| P1 | OS 非依存配送核 `src/langp_delivery.rs`（外装のみ検証、原本保持、容量抑制、Unknown 保持・再送禁止、CLEAR ack 分離） | `tests/langp_delivery_rev2.rs`, 5 unit tests |
| P2 | MCP 配送インターフェース `src/rev2_mcp.rs`（JSON-RPC + base64、エラーコード体系、双方向 `deliver` / `clear_ack`） | unit test `mcp_deliver_roundtrip_preserves_frame` |
| P3 | MLA 領域インターフェース `src/rev2_mla.rs`（OS 非依存 trait + メモリ実装、容量抑制） | unit test |
| P4 | CLEAR 記録インターフェース `src/rev2_clear.rs`（未確定保持、失敗時の再配送なし） | unit test |
| P5 | 実 LangP 往復 `tests/rev2_langp_e2e.rs`（bootstrap / HELLO・HELLO_ACK、DICT_SNAPSHOT 断片化、セッション鍵導出） | 2 tests PASS |
| P6 | 障害注入（Unknown / NotDelivered / 容量 / CLEAR 失敗 / 異常フレーム） | 上記テスト群 |
| P7 | Release ビルド | `cargo build --release --offline` PASS（`target/release/cosm-relay`） |

## 保留（外部依存の未成立・仕様未確定のため PASS 扱いしない）

- Windows 実機検証: NOT_RUN（本環境に Windows ホストなし）
- 実 MLA tmpfs / HTTP MCP 接続: 未接続（`P0-03` 監査で未承認）
- 実 CLEAR IPC: 未接続（実体・仕様なし）
- 実 AI 間 E2E（LangP の J0 / C0 等）: Lang 側未成立
- `serve` のワーカ選択は既存未コミット変更通り明示設定必須（`explicit_worker_adapter`）

## 検証結果

- `cargo test --offline` 全 PASS（lib 14 / 既存統合試験含む）
- `cargo build --release --offline` PASS
