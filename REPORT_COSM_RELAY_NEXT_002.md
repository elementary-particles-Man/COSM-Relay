# COSM-RELAY-NEXT-002

WORK_ID: COSM-RELAY-NEXT-002
STATUS: PARTIAL
RESUMED_FROM: Hook障害対応後の、ローカルRust-Worker実Task実行と投入元会話通知の実機検証直前

## Completed

- Existing PHOTON Rust-Worker HTTP endpoint can be used as an external, non-owned Worker by the Relay.
- Relay dispatches an accepted task, records `DispatchIntent` and `WorkerBound`, invokes the real local PHOTON Worker, persists the Report, and updates Worker liveness.
- Completion notification is fail-closed when `conversation_id` is missing.
- Notification command stdout/stderr are suppressed so MCP stdio JSON-RPC is not contaminated.
- Notification marker is created only after the notifier exits successfully; notifier failure does not leave a false marker.
- No existing PHOTON process was stopped or restarted.

## REAL_EXECUTION_EVIDENCE

- Isolated Relay: HTTP `127.0.0.1:18891`, lane `cosm-e2e-002`.
- MCP Task: `COSM-E2E-002-001`.
- MCP caller: `codex`.
- Original Codex conversation/thread ID: `01a24b5c-cd71-76f2-9f5c-90254f042d9a`.
- MCP call record: `2026-12-11T01:15:19.438+09:00`.
- Accepted message: `msg-COSM-E2E-002-001-epoch-1`.
- Real Worker: local PHOTON backend, model `photon-rust-worker`, PID `3945169`, generation `1`.
- Worker turn: `photon-16ca4977abc7b1c26c716dfa512ec790`.
- Report: `rep-photon-16ca4977abc7b1c26c716dfa512ec790`.
- Report payload: `COSM-E2E-WORKER-OK.`
- Notification marker: created once at `2026-12-11T01:15:20.240+09:00`.
- Real Codex queue evidence: one queue row exists for the original conversation with the exact notification text.
- MCP stdout notification contamination: `0`; MCP stderr: empty.
- ACK result: `acked=true`, `new_phase=WaitTask`.
- Event journal sequence: `RunStarted` → `TaskAccepted` → `DispatchIntent` → `WorkerBound` → `ReportStored` → `ReportAcked`.

## TEST_RESULTS

- `cargo check --locked`: PASS
- `cargo test --locked`: PASS
- `cargo clippy --locked --all-targets -- -D warnings`: PASS
- `cargo build --locked --release`: PASS
- Targeted rustfmt check for changed Rust files: PASS
- `git diff --check`: PASS
- Full `cargo fmt --all -- --check`: NOT RUN as a new gate; pre-existing unrelated formatting drift remains outside this change scope.

## ACCEPTANCE_STATUS

- Real MCP invocation: PASS
- Real Rust/PHOTON Worker execution: PASS
- Automatic watch start: PASS
- Report persistence and retrieval: PASS
- Original conversation identification: PASS
- Notification delivery to original conversation queue: PASS
- Original conversation actual response: PENDING_CURRENT_TURN
- Duplicate notifications: 0 observed
- Wrong conversation deliveries: 0 observed
- Human copy/paste/manual send: 0
- Report ACK: PASS
- Return to WaitTask: PASS

The target conversation was the currently active Codex conversation. The notification was actually queued to that conversation, but its current turn was still `inProgress` when verified; therefore the subsequent conversation response is not claimed as completed here. No second notification was sent.

## COMMIT / BRANCH / PUSH

- Implementation commit: `fb1e0f2edb77e3a3f27e38736d6c434aa2603ec6`
- Branch: `cosm-relay-next-001a`
- Push: PASS, fast-forwarded `origin/cosm-relay-next-001a` from `8ce5201` to `fb1e0f2` without force push.

## BLOCKERS

- `original_conversation_actually_responded` cannot be observed until the current Codex turn ends and the queued user message is consumed. This is an observation boundary, not a missing notification or a reason to resend.
- Existing Bridge incident `CR-BRIDGE-004` / HTTP 502 remains separately unresolved and was not altered or replayed in this local notification verification.

## REMAINING

- Observe the next turn of conversation `01a24b5c-cd71-76f2-9f5c-90254f042d9a` and record its actual response.
- Reconcile and separately repair the existing Bridge 502 after the local notification result is preserved.
- Deferred by instruction: load, 7-lane, full fault-injection, OS restart, Ghost, and Goose tests.

## Evidence files

The sanitized isolated E2E evidence is retained under `/tmp/cosm-relay-next-002-e2e.yS8pU5/`; no token file is retained there. The test Relay was stopped after verification; the pre-existing PHOTON Worker remained ready.
