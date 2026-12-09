# COSM-Relay 運用マニュアル

## 0. この文書の位置付け

本書は、リポジトリ内の現行 Rust 実装、Rev.0.1-Draft の基本・詳細設計書、既存の `SITE_SETUP.md` / `RUN_BRIDGE_LOCAL.md`、Fastpath 実機検証記録を突き合わせた運用手順です。対象は、固定レーン上で Supervisor（ChatGPT/Sites）と Worker（Codex app-server）を接続する COSM-Relay です。

実証済みと未検証を区別します。

- **PASS**: 実装・テスト・記録で確認済み。
- **NOT_RUN**: 手順または実装はあるが、この文書作成時に実行していない。
- **BLOCKED**: 外部サービス、権限、または接続経路が必要で、現行記録では成立していない。
- 本書作成では停止・再起動・外部トンネル変更・Sites の再デプロイを実施していません。

### 0.1 現行の操作面

| 面 | 現行操作 | 用途 |
|---|---|---|
| ローカル CLI | `doctor`, `status`, `serve`, `mcp-server`, `pause`, `resume`, `stop` | 診断、デーモン起動、ローカル管理 |
| HTTP Gateway | `GET /status`, `POST /submit`, `GET /report`, `POST /ack`, `POST /finish` | Bearer 認証付きの外部接続 |
| MCP stdio | `status`, `submit`, `get_report`, `ack` | Supervisor MCP アダプタ。現行実装では `finish` は MCP ツールとして公開しない |
| Unix IPC | `Status`, `Pause`, `Resume`, `Stop`, `Interrupt`, `ExportRaw` | デーモン内のローカル制御。`Interrupt` は未対応 |

HTTP の5エンドポイントとMCPの4操作は別物です。既存資料の「5 MCP tools」という記載は現行コードと一致しないため、実運用では上表を優先してください。

## 1. 前提環境

### 1.1 必須

- Linux 上の本リポジトリと Rust/Cargo。
- `target/release/cosm-relay`（リリースバイナリ）または Cargo でビルドした同名バイナリ。
- Worker 接続時は `/home/flux/.local/bin/codex` または `CODEX_BIN` で指定する Codex CLI。
- `serve` には空でない `RELAY_AUTH_TOKEN` または `--token` が必須です。運用では環境変数を使用し、トークンを引数・ログ・Site のクライアントコードに出さないでください。
- 対象 lane に対応する Codex thread ID。`serve` は `CODEX_TEST_THREAD_ID` または `--thread` を使います。

### 1.2 状態ディレクトリと固定レーン

状態ディレクトリは `COSM_RELAY_STATE_DIR`、次に `TUFF_RELAY_STATE_DIR`、未設定なら `$XDG_STATE_HOME/cosm-relay`（通常は `$HOME/.local/state/cosm-relay`）です。検証用の独立運用では、レーンごとに専用ディレクトリを用意してください。

レーンは1つの Supervisor スレッド、1つの Worker スレッド、1つのリポジトリ作業レーンに固定します。同じ lane を複数プロセスで起動しないでください。ジャーナルと lane lock が重複起動を拒否します。別 lane は状態ディレクトリとジャーナルを分離して運用してください。

## 2. ビルドと事前診断

作業ツリーの変更を確認してから実行します。

```bash
git status --short
cargo build --release
target/release/cosm-relay doctor
```

`doctor` は状態ディレクトリ、リポジトリルート、Rust toolchain、Codex 実行ファイルの存在を表示します。`doctor` は接続試験ではありません。`READY` が出るまで Worker thread の `thread/resume` 成功を確認できません。

通常の回帰確認は次です。

```bash
cargo test --all
```

`tests/codex_live_turn.rs` は実際の Codex thread 状態を使うため、対象 thread が別プロセスで使用中なら `thread-store conflict` で失敗します。この場合、既存スレッドを奪ったり停止したりせず、`FAIL` ではなく「外部 thread 使用中のため再実行不可」と記録してください。mock/core/adapter のテスト成功だけを live ChatGPT 接続成功と扱わないでください。

## 3. 設定と安全な起動

秘密値をシェル履歴・成果物に残さない運用例です。値は画面・ログ・レポートに表示しないでください。

```bash
export COSM_RELAY_STATE_DIR="/tmp/cosm-relay-<lane>"
mkdir -p "$COSM_RELAY_STATE_DIR"
chmod 700 "$COSM_RELAY_STATE_DIR"
export RELAY_AUTH_TOKEN="<ローカルで安全に注入した秘密値>"
export CODEX_TEST_THREAD_ID="<対象Codex thread ID>"
export CODEX_BIN="/home/flux/.local/bin/codex"
```

Worker 接続を含むデーモン起動は次です。

```bash
target/release/cosm-relay serve \
  --lane <固定レーンID> \
  --bind 127.0.0.1:18888
```

`serve` は `RELAY_AUTH_TOKEN` を読み、loopback に HTTP Gateway、状態ディレクトリ配下の `ipc/<lane-id>.sock` に Unix IPC、LaneDriver による Codex 接続を起動します。成功時は概ね次を表示します。

```text
HTTP Gateway listening on 127.0.0.1:18888
IPC Server listening on ".../ipc/<lane-id>.sock"
COSM-Relay daemon running for lane <lane-id> (PID: <PID>)
READY
```

`READY` 前に `thread/resume` が失敗した場合、起動失敗として扱います。`--token` も使用できますが、シェル履歴に秘密値が残るため通常運用では推奨しません。空トークンでの `serve` は fail-closed で拒否されます。

## 4. 既存 Codex スレッドとの接続

1. lane の固定ID、対象リポジトリ、Worker thread ID を事前に決めます。
2. `CODEX_TEST_THREAD_ID` または `--thread` に対象 thread ID を設定します。
3. `serve` を起動し、`READY` の有無だけを確認します。thread ID、トークン、Authorization ヘッダは報告に書きません。
4. `status` で lane が `WaitTask` であることを確認してから、最初の task を投入します。

既存の本番・監督スレッドを無断で移行したり、同一 thread に同時 writer を作ったりしないでください。現行記録では、ChatGPT Web から localhost のカスタム MCP へ直接接続する経路は成立しておらず、正式な Sites 公開または承認済み HTTPS 経路が必要です。実際の Supervisor 接続は検証記録上 `NOT_RUN/BLOCKED` です。

## 5. レーン状態と通常運用

### 5.1 状態確認

ローカル CLI:

```bash
target/release/cosm-relay status --lane <固定レーンID> --json
```

CLI の実装は指定 lane の状態を状態ディレクトリから読み、JSON を標準出力へ出します。HTTP:

```bash
curl -sS \
  -H "Authorization: Bearer $RELAY_AUTH_TOKEN" \
  "http://127.0.0.1:18888/status?lane_id=<固定レーンID>" | jq .
```

確認項目は `phase`, `binding_epoch`, `active_task`, `pending_report`, `is_decision_required`, `pause_requested` です。Site 側でも必ず最初に `status` を呼び、`execution_mode: live` と実データを確認します。未接続時に mock 値を返してはいけません。

### 5.2 task 投入

```bash
curl -sS -X POST \
  -H "Authorization: Bearer $RELAY_AUTH_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"lane_id":"<固定レーンID>","task_id":"<一意なtask ID>","payload_json":"<JSON文字列>","in_reply_to":null}' \
  "http://127.0.0.1:18888/submit" | jq .
```

`payload_json` はJSON文字列として渡します。task ID と同一内容の重複は既存結果を再利用し、同一IDで異なるバイト列を渡すと競合になります。未確認の成功を返さず、応答と後続 report を実データで確認してください。

### 5.3 report 取得と ACK

```bash
curl -sS \
  -H "Authorization: Bearer $RELAY_AUTH_TOKEN" \
  "http://127.0.0.1:18888/report?lane_id=<固定レーンID>" | jq .
```

`report_available`, `report_id`, `is_decision_required`, `payload_utf8` を保存し、`payload_utf8` を書き換えずに監督側へ返します。受領・内容確認後、同じ `report_id` だけを ACK します。

```bash
curl -sS -X POST \
  -H "Authorization: Bearer $RELAY_AUTH_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"lane_id":"<固定レーンID>","report_id":"<取得したreport_id>"}' \
  "http://127.0.0.1:18888/ack" | jq .
```

ACK 前に report payload と SHA-256 を記録し、秘密値が含まれていないことを確認します。ACK 後も journal の重複排除と決定状態は消えません。

## 6. 判断待ち

Worker report が明示的な `DECISION_REQUIRED`（JSON の `status` または行頭マーカー）を含む場合だけ、判断待ちとして扱います。ACK は受領確認であり、判断の代行ではありません。ACK 後は `WaitDecision` に留まり、新規 task を投入しません。

監督者の決定が得られたら、`in_reply_to` に元 report ID を設定した継続 task を送ります。決定文を曖昧な自然言語で補完せず、監督者の承認内容をそのまま payload に含めます。判断権限がない場合は `DECISION_REQUIRED` として停止し、無断で進めないでください。

## 7. pause / resume / stop と安全な停止

現行 CLI:

```bash
target/release/cosm-relay pause  --lane <固定レーンID>
target/release/cosm-relay resume --lane <固定レーンID>
target/release/cosm-relay stop   --lane <固定レーンID>
```

`pause` は新規 dispatch を抑止し、active work を消しません。`resume` は再開要求です。`stop` は停止イベントを journal に記録します。停止時の状態を消すために状態ディレクトリを削除したり、journal を編集したりしないでください。

HTTP の `POST /finish` は次の形式です。現行 HTTP Gateway では `Stopped` へ遷移させ、デーモンのループ終了を要求します。

```bash
curl -sS -X POST \
  -H "Authorization: Bearer $RELAY_AUTH_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"lane_id":"<固定レーンID>"}' \
  "http://127.0.0.1:18888/finish" | jq .
```

実行中の外部プロセスを `kill` する停止手順、Quick Tunnel の停止、状態削除は本書作成時には実施していません。通常は未 ACK report、判断待ち、active task、外部 turn の状態を確認してから、承認済みの `finish` または CLI `stop` を使います。IPC の `Interrupt` は現行コードが `NOT_SUPPORTED` を返すため、成功扱いにしません。

## 8. Sites / Quick Tunnel 接続

ChatGPT Sites はローカル loopback を直接見られません。接続には、承認済みの TLS HTTPS reverse proxy / tunnel が必要です。Quick Tunnel の `trycloudflare.com` URL は起動ごとに変わり得るため、古い URL を固定設定に残さず、現在の起動ログ・proxy 設定から取得して Site の backend URL を更新し、再デプロイ／再公開後に `status` で確認します。

Site の秘密はサーバー側 Secret `RELAY_AUTH_TOKEN` に設定し、ブラウザ側 HTML/JavaScript、prompt、公開ログ、Git、レポートに実値を出しません。Site は個人または workspace 内の private access とし、初回は read-only の `status` だけで疎通確認します。`SITE_PROMPT_STATUS_ONLY.txt` は status-only 用、`SITE_PROMPT_LIVE.txt` は現行HTTP 5操作用、`SITE_PROMPT_MANUAL_OPS.txt` は固定 `poc-fastpath-007` の4操作Site用です。Site の実際の公開・接続は人手操作が必要で、既存記録では live supervisor task は `NOT_RUN` です。

## 9. 認証と観測された／想定される障害

HTTP Gateway は `Authorization: Bearer <token>` の完全一致を要求します。未設定・空値・欠落・誤値は fail-closed です。lane の不一致は adapter または外部 status proxy の範囲で拒否されます。

| 症状 | 切り分け | 対応 |
|---|---|---|
| `401` | Authorization が欠落、Bearer 形式不一致、秘密未設定、Site が別 Secret を参照 | URL、Secret 名 `RELAY_AUTH_TOKEN`、Bearer 形式を確認。実値をログへ出さない |
| `403` | 固定 lane と要求 lane の不一致、status-only proxy の許可 lane 外 | Site / proxy / request の lane ID を同一にする。別 lane を試すために制限を外さない |
| `530` | Quick Tunnel / Cloudflare 経路が backend に到達していない可能性 | daemon の loopback bind、proxy の upstream、Tunnel の現在URLと起動状態を順に確認。Site を再デプロイする前にURLを再取得 |
| `SECRET_UNSET` | Site または proxy のサーバー側 Secret が未設定・参照名不一致の可能性 | `RELAY_AUTH_TOKEN` をサーバー側設定へ再設定。値を表示・echo・payload 化しない |
| `READY` が出ない | Codex 実行ファイル、thread/resume、設定、既存 thread writer の問題 | `doctor` と起動ログを確認。既存 thread を停止せず、writer conflict は再実行条件を調整 |
| `404` | HTTP method/path が現行実装と違う | `/status`, `/submit`, `/report`, `/ack`, `/finish` と method を確認 |
| `400` | JSON形式、lane、task/report ID、状態遷移が不正 | 応答の error と lane status を保存し、同じ副作用要求を盲目的に再送しない |
| report がない | Worker turn 未完了、report 取得前、または既に ACK 済み | `status` を確認し、pending report の有無と report ID を再確認 |

`401` と `403` は Fastpath 記録で確認済みです。`530` と `SECRET_UNSET` は本リポジトリの実装テスト記録では該当行を確認できなかったため、上表は運用時の切り分け項目として記載しています（本書作成時の実証状態は `NOT_RUN`）。

## 10. 障害復旧と再接続

1. まず `status`、daemon 標準出力、HTTP status code、lane ID、task/report ID を収集します。Token、Authorization ヘッダ、payload の秘密部分は収集しません。
2. `active_task`、`pending_report`、`is_decision_required`、`binding_epoch` を確認します。
3. 送信結果が不明なときは同じ write を即時再送せず、journal と authoritative な report/status を照合します。Relay は distributed exactly-once を保証しません。
4. daemon の再起動が必要な場合は、未確認状態を保ったまま、同じ状態ディレクトリ・lane を使います。状態ディレクトリ削除、journal 編集、別 lane への付け替えはしません。
5. Quick Tunnel の再接続では現在の HTTPS URLを再取得し、Site backend URL を更新してから read-only `status` を確認します。既存の古い tunnel URL を再利用しないでください。
6. 判断待ちを再開する場合は、元 report ID への `in_reply_to` を持つ継続 task のみを送ります。

## 11. セキュリティ境界

- daemon はデフォルト loopback (`127.0.0.1:18888`) に bind し、外部公開は承認済みの TLS 経路だけに限定します。
- Bearer token は環境または Site の server-side secret で管理し、コマンド履歴、ソース、prompt、ログ、report、スクリーンショットへ出しません。
- state directory は `0700`、IPC directory は `0700`、IPC socket は `0600` を維持します。
- lane ID は固定し、別 lane への参照・投稿・報告取得を許可しません。
- task/report の UTF-8 payload と SHA-256 を変更せず、外側の typed envelope と混同しません。
- mock、preview、schema 検証を live upstream 接続の証拠として扱いません。
- UI scraping、承認 bypass、未承認の tunnel/SaaS 作成を行いません。

## 12. 検証根拠と未確認事項

根拠ファイルは `COSM-Relay_基本設計書_Rev0.1-Draft.md`、`COSM-Relay_詳細設計書_Rev0.1-Draft.md`、`SITE_SETUP.md`、`RUN_BRIDGE_LOCAL.md`、`REPORT_FASTPATH_002.md`〜`REPORT_FASTPATH_008.md`、`RESULT_FASTPATH_*.json`、`release_process_e2e_evidence.json`、`src/main.rs`、`src/adapters/http_gateway.rs`、`src/adapters/mcp_server.rs`、`src/ipc.rs`、`src/runtime.rs`、`tests/` です。

Fastpath 記録では、journal/replay、lane isolation、Bearer 認証の `401`、wrong-lane の `403`、mock 3-round、Codex app-server の一部 live turn、HTTP/MCP adapter は PASS とされています。一方、既存 ChatGPT Web/Sites からの実開発 task acceptance、長時間再接続、外部 Site の継続 live 接続は `NOT_RUN` または `BLOCKED` です。

本書作成時の確認結果:

- **PASS**: 現行 CLI のサブコマンドと HTTP route、MCP 4操作、fail-closed token、IPC 権限、Site prompt の役割分担をソース・資料で照合。
- **FAIL/環境依存**: `cargo test --all` は `tests/codex_live_turn.rs` で既存 thread の `active writer` により失敗。これは本書の編集不備ではなく、共有 thread の同時使用状態です。
- **NOT_RUN**: 停止、再起動、Quick Tunnel 再作成、Sites 再デプロイ、既存 Supervisor thread の live 接続、530/SECRET_UNSET の再現。

## 13. 変更・ロールバック

本タスクの変更対象はこの Markdown ファイルだけです。製品ソース、設計正本、Relay 設定、token、tunnel、既存プロセス、Codex thread は変更していません。受入確認前は作業ツリーに保持します。ロールバックはこのファイルを削除または直前の版へ戻すだけで、Relay の状態・journal・外部接続には影響しません。