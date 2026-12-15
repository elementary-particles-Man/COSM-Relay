# COSM Relay Observer P0 検証報告

WORK_ID: COSM-RELAY-OBSERVER-P0 | STATUS: PARTIAL

## 基準・成果

- Baseline: `69e173b91b9776a7147a41b2ec047c730044c7ad`
- Branch: `cosm-relay-observer-p0`
- Verification worktree: `/tmp/cosm-relay-observer-p0-verify`
- 変更対象: `src/bin/cosm-relay-observer.rs` のみ（既存Relay本体、CSE/CLEAR、Cargo依存は変更なし）
- 最終実装Commit: `8df5601`（`src/bin/cosm-relay-observer.rs` のclippy修正・stale socket復旧）
- Push: PASS（実装Commitと検証報告Commitを対象branchへfast-forwardで通常push済み）。force push、main merge、deploymentは未実施。

## 修正内容

1. `cargo clippy --all-targets -- -D warnings` を阻害していたboolean判定とtool spec型を最小修正。
2. daemonがSIGTERM等でsocketファイルを残した場合、接続確認で稼働中daemonを保持し、`ConnectionRefused`/`NotFound` のstale Unix socketだけを再取得する `bind_observer_socket` を追加。
3. 稼働中socketを置き換えないこと、stale socketを再利用できること、登録済みprocess identityが変化した場合に拒否することを単体テストへ追加。

## 実行コマンド・結果

対象: Rust 1.95.0 / Cargo 1.95.0 / `x86_64-unknown-linux-gnu`

| コマンド | 結果 |
|---|---|
| `cargo check --locked` | PASS |
| `cargo test --locked --bin cosm-relay-observer` | PASS: 4 passed, 0 failed |
| `cargo test --locked` | PASS: 37 passed, 0 failed（Observer、既存Relay unit/integration/E2Eを含む） |
| `cargo clippy --locked --all-targets -- -D warnings` | PASS |
| `cargo build --locked --release` | PASS |
| `git diff --check` | PASS |
| `cargo fmt --all -- --check` | NOT PASS: 既存の全体format drift（Observer原実装と既存integration testを含む）。format専用の大量差分は今回作成していない。 |

## 実機観測証跡

### 実mcpfs接続

既存 `/mnt/thpdoc/dev_support/mcpfs/target/release/mcpfs-fusefs` を使用し、空のowner-only mount directoryで実行した。

```text
mcpfs rmcp: 3.6.0
mount: mounted
tools: ack, discover, get_task, heartbeat, inbox, record_message,
       record_prompt, record_task, register, report
discover_exit=0
unmount_exit=0
```

`discover` の実結果は `ok=true`、service=`COSM-Relay`、schema=`1`、poll_seconds=`60`。証跡ディレクトリ:

- `/tmp/cosm-observer-p0-mcpfs-call-state.7zkZVV`

### 登録・Task・通知・重複抑止・宛先分離

2つの独立したsleep process PIDを登録し、mcpfs経由で次を実行した。

```text
caller_register=0
worker_register=0
task_recorded=true
duplicate_task=true
report_ok=true
duplicate_report=true
notices=1
wrong_recipient_notices=0
final_status=completed
notice_kinds=["completed"]
journal_events=4
```

raw tokenは出力・保存していない。証跡ディレクトリ:

- `/tmp/cosm-observer-p0-flow-state.XqyjGv`

### 強制終了後のdaemon再起動・journal復旧

同じstate directoryで、daemonを強制終了してsocketを残す条件から再起動した。修正前は再起動が `AddrInUse` で失敗し、Taskが読めなかった。修正後は次を実測した。

```text
first_events=4
recovered_status=completed
recovered_report=recovery-completed
recovered_notices=1
notice_kind=completed
restart_mount=1
second_events=4
```

証跡ディレクトリ:

- `/tmp/cosm-observer-p0-recovery2-state.YlYJty`

### 決定論的異常系

実装本体の`tick`/`State::open`を通るunit testで以下を確認した。

- 期限超過Taskへのstatus requestを1回だけ生成。
- さらに期限超過後にownerへのabnormal noticeを生成。
- 同一条件の次tickでjournal sequenceを増やさず重複通知しない。
- replay後もTask、notice、alerted状態を保持。
- process identity変更をheartbeatで拒否。

## 受入条件の状態

| 条件 | 状態 |
|---|---|
| 複数主体の独立登録 | PASS（実mcpfs、2 PID） |
| PID再利用による誤認防止 | CONDITIONAL: boot ID + PID + process start timeの照合とidentity変更拒否はPASS。OS上で同一PIDを再利用させる試験はNOT_RUN。 |
| 正常な長時間作業への不要介入防止 | CONDITIONAL: deterministic watchdog test PASS。実時間60秒pollでの長時間無介入試験はNOT_RUN。 |
| 無応答時の状況説明要求 | PASS（実装本体のtick unit test） |
| 異常終了時の通知 | PASS（実装本体のtick unit test） |
| 正常終了時の通知 | PASS（実mcpfs） |
| 重複通知防止 | PASS（duplicate reportでnotice 1件） |
| 別主体への誤通知防止 | PASS（worker inbox 0件） |
| ログ永続化と再起動復旧 | PASS（実daemon再起動 + 実mcpfs再取得） |
| 実mcpfs経由のMCP呼出し | PASS（FUSE mount、tools/list、discover、Task flow） |
| 既存Relay機能の回帰試験 | PASS（既存全test 37件） |

## MCP Tasks Extension / rmcp調査

- mcpfsは固定 `rmcp = 3.6.0` を使用し、`ClientLifecycleMode::Auto` で `2026-07-28` を優先、legacy versionに `2025-11-25` を指定している。
- Observerは意図的に既存Relayと同系統のnewline stdio JSON-RPCを実装し、initialize responseは `2024-11-05`。`server/discover`、2026-07-28のper-request metadata lifecycle、Tasks Extension、task progress/cancel/update通知は実装していない。
- 実mcpfsではlegacy discovery fallback後にmountとtool呼出しが成立した。したがって「現行mcpfsとの実接続」はPASSだが、「2026-07-28 Tasks Extension互換」は未成立であり、PASS扱いしない。
- 重複削減候補は、将来のTasks対応時にmcpfs/rmcpのversion negotiation・transport境界を既存アダプタとして再利用すること。今回、依存追加やObserverへのrmcp組込みは行っていない。

## NEXT-002との再利用境界

既存 `SupervisorMcpServer`、`monitor.rs`、`codex` queue notifierは、実Relayのdispatch、worker report、ACK、投入元conversation通知を既に担当している。Observerの`record_task`は「既に委譲されたTaskの観測」であり、dispatchやWebUI prompt captureを行わない。将来は既存Relay側のイベント境界からObserverへ記録するadapterを検討するが、今回重複実装・CSE/CLEAR先行実装はしていない。

## 残存課題 / NOT_RUN

- 2026-07-28 MCP Tasks Extensionおよび現行rmcpのnative server実装。
- 既存Relay/mcpfs taskのObserver自動統合、OS/browser/WebUI prompt capture。
- OS-level advertisement、caller認証、同一PID再利用を実際に発生させる試験。
- 実時間pollを待つ長時間watchdog、load、clock discontinuity、fault injectionの拡張試験。
- stale caller rebind/recovery、retention、通知adapter。
- CSE/CLEAR鍵所有、暗号化、tamper-resistant journal（指示どおりDEFERRED）。
- 全体format driftの整理。今回の機能修正の受入根拠には含めない。

## 次工程

1. 既存Relayのdurable event境界からObserver記録へ接続する設計承認後、重複しないadapterを実装。
2. 2026-07-28 Tasks Extensionを採用する場合は、Tasksの状態・owner・progress・cancel・retention契約を先に確定し、Observerの現行legacy入口とは別受入試験にする。
3. caller認証とCSE/CLEAR保護境界が承認された後、private development journalを本番秘密情報へ拡張する。

stop_reason: ACCEPTANCE_REMAINS
last_checkpoint: stale socket修正、全Rust試験、実mcpfs flow、再起動復旧を確認済み
repeated_failure: 修正前の再起動は stale `observer.sock` により `AddrInUse`（1回観測、修正後再試験PASS）
new_evidence: 実mcpfs mount/discover/Task flowおよび強制終了後のjournal replay
remaining_items: 上記NOT_RUNとTasks Extension未実装
next_safe_action: 既存Relayイベント境界とTasks契約の別WORK設計
