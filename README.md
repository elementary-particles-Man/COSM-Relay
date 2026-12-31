# COSM-Relay (Rev.3.1 LAN Profile)

**軽量で堅牢な御用聞き。存在の監督官ではない。**

COSM-Lang による存在間通信のための、完全 Rust・完全決定論・Linux 先行の双方向配送基盤です。

## 構成

- `src/core.rs`: LangP wire 検証（`TOKEN:u8 | FLAGS:u8 | LEN:u16be | PAYLOAD`）、明示宛先配送、配送/意味受理/実行結果の分離、自動再送禁止
- `src/gate.rs`: 門番（LAN プロファイル、既定 WAN 非公開、自己申告/認証済み識別子の分離、WAN ゼロトラスト拡張境界）
- `src/presence.rs`: 揮発性人数把握（主体数/接続数分離、切断時即解放）・呼称優先順位（1.本人希望 2.人間側表示設定 3.識別用暫定表示）・重複通知
- `src/staging.rs`: MLA `LangTmpfsContract` 接続（処理中トランザクションのみ保持、配送後即解放）
- `src/checkpoint.rs`: `COSM-CLEAR` (`89ee1e9`) Linux UDS 最小進行記録（本文・資格・呼称の強制永続化なし、有界キュー、サービス資格認証＋`<REDACTED>`、`PendingTicket` は非確定）
- `src/transport.rs`: 実 MCP JSON-RPC 2.0 / LangP 双方向 TCP トランスポート（タイムアウト分離）
- `src/runtime.rs`: 統合ランタイム・再接続認識照合支援（自動再送・巻き戻しなし）
- `src/main.rs`: CLI エントリポイント

## ビルド・試験

```bash
cargo test --offline --features mla-tmpfs-core
cargo build --release --offline --features mla-tmpfs-core
```

## 起動・運用

```bash
./target/release/cosm-relay serve --listen 127.0.0.1:18400 --allow-cidr 192.168.0.0/16
```

- 停止時は処理中以外の本文を保持しないため安全に停止可能。
- CLEAR 停止時や記録キュー満杯時も通信を継続し、`CheckpointNotice` で欠落を通知する。
- 再接続時は `reconcile` で双方の進行位置を照合し、再送・再開の判断は通信主体へ委ねる。

## 設計正本

- [`docs/COSM-Relay_基本設計書_Rev3.md`](docs/COSM-Relay_基本設計書_Rev3.md)
- [`docs/COSM-RELAY-IMPLEMENT-001_CLEANUP_AND_CONTRACTS.md`](docs/COSM-RELAY-IMPLEMENT-001_CLEANUP_AND_CONTRACTS.md)
- [`docs/COSM-RELAY-IMPLEMENT-001_REPORT.md`](docs/COSM-RELAY-IMPLEMENT-001_REPORT.md)
