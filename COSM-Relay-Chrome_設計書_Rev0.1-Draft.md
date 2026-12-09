# COSM-Relay-Chrome 基本・詳細設計書

| 項目 | 内容 |
|---|---|
| 文書番号 | CR-CH-001（仮） |
| 版 | Rev.0.1-Draft |
| 作成日 | 2026-11-27 JST |
| 位置付け | COSM-Relay 監督会話継続機構・協議用初稿 |
| 親文書 | TR-BD-001 / TR-DD-001 Rev.0.1-Draft |
| 対象 | Linux開発PC、Chrome、既存ChatGPT監督会話、既存COSM-Relay |

> 通信はMCP、完了検知・通知はRust、Chromeは監督会話への起動通知口。設計・判断・検証は監督GPTと人間が担当する。Chromeアドオンに判断機能を持たせない。

## 0. 確定状態と現在地

- **[F]** 既決の要求・方針。変更しない。
- **[P]** 本稿の設計提案。レビュー後に確定する。
- **[R]** 要実機確認・要協議。実装者の独断で確定しない。
- **[O]** 本会話で直接観測した事実。Codex・Workの報告は区別して記載する。

| 項目 | 状態 | 根拠 |
|---|---|---|
| 既存会話からstatus呼出し | [O] PASS | lane=poc-fastpath-007、WaitTask取得 |
| get_report呼出し | [O] PASS（報告なし応答） | report_available=false |
| submitによる実タスク受付 | [O] PASS | COSM-RELAY-MANUAL-001、accepted=true |
| Runningへの遷移 | [O] PASS | 同一タスクIDをstatusで取得 |
| マニュアル完了報告の取得・ACK | 未確認 | 本稿作成時点では直近観測がRunning。再照会未実施 |
| 固定レーン・Token維持、4操作の中継 | Codex/Work報告およびツール発見で確認 | 正常ACKの実呼出しは未確認 |
| 既存会話の自動起動 | [R] NOT_RUN | 通信成立と別の要件 |
| 7レーン実機並列 | [R] NOT_RUN | 現在のMCPは1固定レーン |

本稿は既存の単一レーン試験を止めない。実装・デプロイ・認証変更・タスク投入を行う指示書ではない。

## 1. 目的・非目的

### 1.1 目的 [F]

Codexからの報告が永続化された時点で、対応する既存監督GPTが報告を取得し、受入評価を経て、既決仕様の次タスクを発行できるようにする。通常系の人間によるコピー、貼付、送信、次ターン起動を0件とする。Chromeを閉じた場合や通信断では報告を保持し、復帰時に失われないこと。

### 1.2 非目的 [F]

- 新規AI、LLM、推論エンジン、課金APIを導入しない。
- 監督GPTを別会話へ移設しない。既存設計正本・ワーカー文脈・権限を維持する。
- RelayおよびChromeアドオンは報告の意味評価、次タスクの選択、仕様決定をしない。
- 無許可のDOM抽出、内部API、Cookie流用、確認画面の自動承認を用いない。
- 通知到達や画面表示を受入完了と混同しない。手動通知退避は完成条件に数えない。

## 2. 全体構成 [P]

```text
監督GPT（既存会話 A）                Chrome拡張（MV3）
   │ status/get_report/submit/ack       ▲ Native Messaging
   │                                  │ wake候補（IDのみ）
   ▼                                  │
既存 Sites / MCP                 cosm-relay-nmh（Rust）
   │ 認証付きHTTPS                    ▲ 読取り専用ローカルIPC
   ▼                                  │
既存 Gateway ────────────── COSM-Relay Core / Journal
                                      │ Codex App Server
                                      ▼
                                  Codex（既存スレッド）
```

監督会話を起動する経路は、Chromeからの許可された起動インターフェース、またはOpenAIの正式なイベント受信経路を候補とする。上図のChrome接続はローカル通知経路であり、ChromeからGPTへの自動起動の成立を意味しない。

既存の1リポジトリ＝1レーン＝1監督会話＝1ワーカーの固定対応を継承する。7レーンの場合、Chrome拡張・Native Hostは共有できるが、監督会話はレーンごとに固定する。複数レーンを単一監督会話へ集約する仕様変更は本稿に含めない。

| 構成要素 | 責務 | 禁止事項 |
|---|---|---|
| Relay Core | 既存のタスク・報告・状態永続化 | 通知送達を理由とする自動ACK |
| Rust Native Host | 未受領報告メタデータの照会・通知 | 本文解析・任意コマンド・タスク発行 |
| Chrome拡張 | 登録済み会話との照合・通知表示・起動経路への引渡し | Secret取得・自動承認・会話の勝手な生成 |
| Sites/MCP | 既存の認証付き通信、原文取得・送信 | 通知をタスクとして解釈 |
| 監督GPT | 報告照会・評価・ACK・次タスク決定 | 未決仕様・権限拡大の独断決定 |
| 人間 | 初期バインド、運転開始、仕様判断、停止・異常対応 | 通常系の中継作業は要求しない |

## 3. GPT起動インターフェース [R: 最優先]

### 3.1 成立性調査

Chrome Native Messagingは公式の拡張APIで、Rust実行ファイルとJSONを交換できる。ただしそれ自体にはChatGPTのターンを開始する機能はない。

2026-11-27の公式検索結果では、OpenAI MCP EventsがWork会話およびdots等でのイベント受信に対応する旨が示されている。詳細ページ本文の取得は失敗したため、通知スキーマ、購読条件、既存の通常Chat会話の再開可否、現在の個人Plugin・Plusでの利用条件は未確認とする。

| 候補 | 検証する内容 | 初稿の扱い |
|---|---|---|
| A: 正式なMCP Events | 既存監督会話へイベントが到着し、新ターンを開始できるか。現行Pluginを継続できるか | P0で優先確認。別Work会話への移行は自動採用しない |
| B: Chromeの公式機能＋ChatGPTが明示的に提供する起動口 | 登録済み会話に通知を渡して自動実行できるか | P0で確認。ChromeのNative Messagingだけでは未成立 |
| C: wait_report | 既存ターン内で長時間待受し、完了後に自動継続できるか | 比較用。タイムアウト、呼出し上限を実測 |
| D: Chrome通知＋人間による会話再開 | 報告の到着を可視化し、同じ会話からMCP取得できるか | 退避路。自動運転ACには不算入 |

自動起動の正規経路が確認できない場合は、Chrome通知を完成扱いしない。状態をSUPERVISOR_WAITとして保持し、R-01へ戻す。DOMへの入力・送信の自動化、内部エンドポイント、APIキー追加等は未承認で実装しない。

MCP Eventsが既存会話で成立した場合、Chromeを進捗表示・停止案内・退避通知専用にできる。Native Hostを必須の遠隔中継器としない。ユーザーのChrome利用方針は維持する。

## 4. バインド・運転許可 [P]

ローカル設定を正本とする。ユーザーが初回に許可したレーン、監督会話、既存Codexスレッド、作業リポジトリだけを対応付ける。会話URLは識別補助であり、MCPクライアントの会話IDを認証した証拠ではない。実際の会話スコープの強制可否はR項目。

```json
{
  "schema_version": 1,
  "lanes": [
    {
      "lane_id": "poc-fastpath-007",
      "binding_epoch": 1,
      "supervisor_ref": "<登録済み監督会話の識別子>",
      "notify_enabled": true,
      "auto_wakeup_enabled": false
    }
  ]
}
```

例示設定であり、現行実行設定ではない。自動起動の初期値はfalse、P0成立とユーザー承認後にtrueを許可する。epoch変更は既存Relayの明示的な再バインド手順に従う。拡張の再起動だけでは変更しない。

会話URL、Chromeプロファイル、タブは初回明示登録。タブIDは揮発性として扱い、同一プロファイルの登録済み会話を照合する。未登録タブ・別会話・別epochへ通知しない。URL照合だけでログイン状態や本人性を保証しない。

## 5. Rust Native Host [P]

### 5.1 実装形態

同一リポジトリに独立した小型Rustバイナリ `cosm-relay-nmh` を追加する案。CoreにChrome依存を持ち込まない。既存のローカルIPCで報告IDと状態が一貫して取得できるか確認し、足りない場合のみ読取り専用のメタデータ照会を追加する。ジャーナルを直接書き換えない。Native Hostは一般ユーザー権限、ネットワーク待受なし、LLMなし、Pythonなし。

初版はIPC照会方式を採用候補とし、1秒間隔（提案値）で登録済みレーンの未ACK報告を確認する。長時間ロックを取得しない。通知のために原文全体を読み込まない。既存IPCで必要な情報が取得できない場合は小さな変更仕様を先に承認する。イベント駆動化は実測で必要なら検討し、初版の必須条件にしない。

### 5.2 通知条件

永続化済みの報告が実際に取得可能であることを正本の状態照会で確認した場合のみ通知する。正常報告・判断要求・失敗報告は区別する。失敗について報告原文が存在しない場合は障害状態として表示し、存在しないreport_idを作らない。Runningや途中delta、単なるHTTP200を完了としない。

### 5.3 Native Messaging契約

ホスト名案：`org.cosm.relay_nmh`。Chrome側はManifest V3のservice workerから `chrome.runtime.connectNative()` を使用する。ホストのmanifestに実行ファイル絶対パスと許可済み拡張IDのみを設定する。

ワイヤ形式：ネイティブバイト順u32のUTF-8 JSON長＋JSON本体。アプリ独自上限16KiB（提案値）を双方向に適用。長さを検証してから確保し、短い読取を考慮する。stdoutはフレーム専用、stderrは機密なし診断専用。未知バージョン・不正UTF-8・不正JSON・上限超過で接続を終了し、状態変更なし。

```json
{
  "v": 1,
  "type": "report_ready",
  "lane_id": "poc-fastpath-007",
  "binding_epoch": 1,
  "report_id": "<Relayの実report ID>",
  "decision_required": false
}
```

識別子はRelayから実際に取得した値。本文、Token、シェル命令、任意URLを含めない。重複識別キーは(lane_id, binding_epoch, report_id)。ホスト側コマンドは `hello` / `snapshot` / `notification_seen` のみを候補とする。notification_seenは表示記録にすぎず、Relay ACKではない。書込み系Core APIをNative Hostに公開しない。

## 6. Chrome拡張 [P]

Manifest V3、最低Chrome 105を候補（現行端末で確認）。Chrome固有APIとの接続は最小限のJavaScriptで行い、状態判定・IPC・通知プロトコルはRust側へ寄せる。拡張内にAIは置かない。WASMは初版では必須にしない。

```text
chrome-extension/
  manifest.json
  service_worker.js    # Native Messaging、通知、起動アダプタ境界
  popup.html           # レーン状態・未処理件数・通知停止
  popup.js
  options.html         # 初回登録・許可済み会話の確認
  options.js
native-host/
  Cargo.toml
  src/main.rs
  src/framing.rs
  src/observe.rs
  src/protocol.rs
  tests/
```

権限は `nativeMessaging`、`storage`、`notifications` を候補とする。必要になった場合のみ登録済みChatGPT originへの限定権限を追加承認する。初期版に全サイトアクセス、cookies、debugger、webRequest、clipboardRead、任意のcontent scriptを付与しない。リモートコードを読み込まない。

Chrome側は次を行う。

1. onStartup/onInstalled、手動再接続時にNative Host接続を確立する。
2. snapshotを受け、現行バインド・未ACK報告と保存済み通知状態を照合する。
3. report_ready受信時、バインドとepochを照合し、重複を除去してローカル通知を表示する。
4. 自動起動が許可済みで、正規の起動口が利用可能な場合のみ起動アダプタへ渡す。それ以外はSUPERVISOR_WAITとして保持する。
5. 接続断で状態をUNKNOWNと表示し、1/2/4/8/16/30秒（提案値、Chromeの実際のスケジューリングに従う）の上限付きバックオフで再接続する。service workerの終了を前提とし、必要に応じて公式alarms機構を用いる（採用時に権限と最小Chrome版を再評価）。

Chrome storage.localにはバインド参照、通知ID、通知状態だけを保存する。Token、報告本文、Cookieは保持しない。拡張の通知停止はCoreの停止とは別操作であり、Codexを中断しない。

## 7. 状態遷移・通信順序 [P]

```text
Codex final report
  → Relay ReportStored / DecisionReportStored（原文永続化）
  → Native Host observes pending report
  → Chrome receives report_ready / または正式MCP Event
  → 通知記録（NOTIFIED）
  → [許可された起動経路が存在する場合] GPT turn開始
  → status + get_report（原文・ID取得）
  → GPTが既決仕様に照らして報告を評価
  → ack（正確なreport ID）
  → statusでACK結果・現行状態を確認
  → 次タスクが既決かつ運転許可内の場合のみsubmit
```

上記は正常系。判断要求の場合、ACKは受領のみを示す。仕様決定や権限変更を意味しない。未決ならWaitDecisionを保持し、人間の決定後に既存のin_reply_to契約を使う。報告受入不合格でも受領と評価結果を区別し、次タスクの扱いは監督が判断する。

| 通知状態（Coreと別） | 意味 |
|---|---|
| PENDING | 報告IDが永続化済み、通知未確認 |
| NOTIFIED | Chrome等が通知を表示／受領。監督ACKではない |
| WAKE_INTENT | 起動要求を記録。実行されたかは未確定 |
| SUPERVISOR_WAIT | 起動不可・監督側未応答・手動退避 |
| RESOLVED | Relayが該当報告のACK済みを確認。通知状態だけ終了 |
| UNKNOWN | 通信断等で現在の状態が不明 |

状態遷移の正本はRelay。通知キャッシュが失われても、snapshotから未ACK報告を再構成する。起動要求の結果が不明なら自動で別ターンを起動しない。公式インターフェースが冪等キーを受理し、同一要求の結果を照会できる場合だけ同じキーで再試行する。確認できない場合はSUPERVISOR_WAITとして照合する。起動済み・監督実行中を信頼できる方法で確認できなければ重複起動を許可しない。

## 8. 7レーン運用 [P/R]

- レーンごとに独立した監督会話・既存Codexスレッド・作業領域・状態・認証スコープを設定する。7レーンの名称は確定しない。
- 一つのNative Hostが許可済みレーンを監視する。IPC照会は独立・有限待ちとし、一つのレーンが停止しても他レーンをブロックしない。
- 通知キューはレーン単位で管理し、同時完了しても別レーンのIDを混ぜない。未ACK報告を破棄しない。初版は1レーンにつき1タスク・1未ACK報告の既存規則に従う。
- 固定レーン用の既存MCPをそのまま7レーンに開放しない。レーン認可・トークンのスコープ・ツール定義は別の設計変更として承認を得る。
- モデル希望値：5.6-luna / low / fast。既存App Serverの実モデルIDと推論強度・サービス設定の可否を確認し、レーン単位に固定する。Chrome通知本文でモデルを変更しない。無断フォールバックを禁止する。未対応なら実際の設定を報告し、選択は人間へ戻す。
- 7レーン同時実行の利用枠・CPU/RAM・I/O・監督同時起動上限は実測する。最初に2レーンの隔離を検証する。

## 9. 障害・退避・停止 [P]

| 障害 | 動作 |
|---|---|
| Chrome終了／再起動 | CoreとCodexは独立継続。未ACK報告保持。復帰時snapshot |
| Native Host終了／IPC断 | UNKNOWN表示、バックオフ再接続。Core再起動しない |
| 通知重複／順序逆転 | 複合キーで照合、現行snapshot優先 |
| 会話消失／ログイン切れ | SUPERVISOR_WAIT、別会話・別アカウントへ転送しない |
| GPT処理中／起動結果不明 | 新規起動を停止して照合。重複ターンを発行しない |
| MCPの530、401、403、SECRET_UNSET | 原文保持。原因表示。URL・Tokenの自動変更なし |
| 判断要求 | 同じ監督に通知。既決範囲外の自動解決なし |
| ジャーナル／状態不整合 | 新規起動停止。既存CoreのReconcileに従う |
| ユーザーの通知停止 | 新規通知・起動要求を抑止。実行中のCodexは別途管理 |
| ユーザーの運転停止 | 既存Relayのpause/stop契約に従う。Chrome閉鎖を停止とみなさない |

手動退避は対象会話を開き、監督GPTにget_reportを依頼する。本文をコピーする必要はない。これは正常自動循環には数えない。

## 10. セキュリティ・配布 [P]

Native Hostは許可済み拡張originとローカルOSユーザー境界を検証する。Chromeのホストmanifestはユーザー領域に登録し、実行ファイルはユーザー管理の固定パスへ配置する。Linuxの例：`~/.config/google-chrome/NativeMessagingHosts/org.cosm.relay_nmh.json`。実際のChromeプロファイルとインストール形態を確認する。拡張IDは配布時に固定する。

状態ディレクトリ0700、設定・通知記録0600を候補とする。パス・実行ファイルの置換を検査し、rootを不要とする。Chrome内から任意パス・シェル・任意レーン・任意URLを指定できないこと。Native Hostは既存のSecretファイルを読む必要がない構成を優先する。トンネル経由でNative Hostを公開しない。通知の内容は必要最小限のID。外部テレメトリなし。

配布はローカル検証用unpacked拡張＋Rustバイナリ＋ホストmanifest登録スクリプトを候補とする。ブラウザストア公開は対象外。アンインストールは拡張とホスト登録のみ削除し、Core・Journal・作業ツリーを保持する。

## 11. 実証・受入試験

以下は未実施の試験計画。既存AC-01〜08を置換しない。PASS/FAIL/NOT_RUN/BLOCKEDで記録する。

| ID | 試験 | 合格条件 |
|---|---|---|
| CH-P0-01 | 正式な起動経路の検証 | 同じ既存監督会話が通知により自動で新ターンを開始。別会話・手動操作なし |
| CH-P0-02 | 通知起動からMCP読取り | 同一レーンの実report ID・原文取得。確認画面等を記録 |
| CH-UT-01 | Native Messagingフレーム | 分割読取・不正長・日本語・切断で安全に処理 |
| CH-UT-02 | レーン・epoch照合 | 未登録・旧epoch・別会話の通知拒否 |
| CH-UT-03 | 通知重複100回 | 同一報告の通知を識別、起動重複なし、ACKなし |
| CH-FT-01 | Chrome／Host停止中の完了 | 復帰後に同一report IDを取得、原文欠損なし |
| CH-FT-02 | 通知後・起動前の切断 | 永続報告から復旧 |
| CH-FT-03 | 起動要求直後の応答喪失 | 自動二重起動なし、照合待ち |
| CH-FT-04 | ACK前後の切断 | 同一IDの再照会、Codex再実行なし |
| CH-IT-01 | 単一レーン3往復 | 初回運転指示以降、人間転送・起動・通常承認0件（AC-01） |
| CH-IT-02 | 実開発タスク | 報告原文取得・受入確認・ACKまで実測（AC-07） |
| CH-IT-03 | 2レーン並列／片側判断待ち | 他方継続、誤配送0件（AC-05） |
| CH-IT-04 | 7レーン同時完了 | 誤配送・重複・未回収0件、利用枠・遅延を記録 |
| CH-IT-05 | 長時間ターン・ChatGPT側終了 | 自動再開の可否、未ACK保持、復旧を実測（AC-08） |
| CH-IT-06 | 停止・権限・利用制限 | 停止後の新規起動なし、無断承認・無断課金なし |

計測項目：ReportStored→通知、通知→GPT起動、起動→get_report、ACKまでの各遅延、CPU/RSS、通知件数、再接続回数、人間操作数。初期目標値はローカル通知2秒以内（IPCが正常な場合の提案）。GPT起動までのSLAは実測前に宣言しない。

## 12. 実装ロードマップ [P]

| 工程 | 内容 | ゲート |
|---|---|---|
| CH-P0 | 正式MCP Events・Chrome起動口・wait_reportの成立性 | 既存会話の起動条件を確認。未達なら自動化未達を記録 |
| CH-P1 | Native Host＋Chromeローカル通知の最小PoC | 既存Core無変更で可能な範囲、ダミー報告と実報告を区別 |
| CH-P2 | 実報告メタデータ接続、再接続・通知状態 | 1レーン、非侵襲試験。書込み権限追加なし |
| CH-P3 | 成立した公式起動アダプタを接続 | 既存会話3往復、原文・ACK実測 |
| CH-P4 | 2レーン分離から7レーンへ拡張 | 隔離、同時実行上限、停止・復旧試験 |

CH-P0とCH-P1は独立検証可能。ただし自動起動未成立のままChrome拡張を無人運用の完成品としない。現行のMANUAL-001を中断せず、追加Codex指示は設計レビュー後に行う。

## 13. 協議事項・今回の設計判断

| ID | 内容 |
|---|---|
| CH-R01 | 通常Chatの同一会話を正式に再起動できるか。MCP Eventsの現行Plugin適用可否 |
| CH-R02 | 現行IPCが未ACK報告IDを返せるか、原文なしのメタデータ照会が可能か |
| CH-R03 | Chromeプロファイル・拡張ID・配布形態、監督会話バインドの強制範囲 |
| CH-R04 | 7レーンのMCP認証分離、モデル設定、同時実行制限 |
| CH-R05 | 照会周期、フレーム上限、起動冪等性、通知の保存期間の実測確定 |

本稿で追加提案したものは、Native Hostの分離、ローカルIPC照会、通知専用のChrome最小JS、通知状態の別管理、正規起動口の先行実証、1秒/16KiB等の暫定値である。ユーザーによる確定はまだ行われていない。既存Core・設計正本・Site・トンネルは変更していない。

## 14. 参照資料・確認範囲

- 既存 COSM-Relay リポジトリの `COSM-Relay_基本設計書_Rev0.1-Draft.md`（TR-BD-001）: commit `92050755dc06556821d782be70f8587a1f36bb3e` の本文を再取得。既存1レーン固定対応、R-01、AC-01〜08、権限境界を継承。
- 同 `COSM-Relay_詳細設計書_Rev0.1-Draft.md`（TR-DD-001）: 同commitから再取得したが、ツール表示の一部が省略されたため今回の再精読は部分確認。永続化、復旧、Supervisor Adapter、セキュリティ、試験の表示範囲を参照。実装前に全文を再照合する。
- 2026-11-27の監督会話における実ツール応答、Codex FASTPATH-009/010およびWork報告。
- Chrome Native Messaging（本文確認済）: https://developer.chrome.com/docs/extensions/develop/concepts/native-messaging
- Chrome extension service worker lifecycle（本文確認済）: https://developer.chrome.com/docs/extensions/develop/concepts/service-workers/lifecycle/
- OpenAI MCP Events（公式検索結果のみ確認、詳細本文未読）: https://developers.openai.com/plugins/build/mcp-events

**本稿の完成条件は設計協議に使える初稿の作成であり、Chrome通知・GPT自動起動・7レーンの実証完了ではない。**
