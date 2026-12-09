# COSM-Relay mcpfs Integration Evidence

| Item | Evidence |
|---|---|
| WORK_ID | `COSM-RELAY-MCPFS-INTEGRATION-001` |
| Local repository | `/mnt/thpdoc/Develop/COSM-Relay` |
| Remote | `https://github.com/elementary-particles-Man/COSM-Relay.git` |
| Local HEAD at verification | `92050755dc06556821d782be70f8587a1f36bb3e` |
| Remote `main` at verification | `51d218d8c2c339b719212cc54d0c824d1d14c1a6` |
| mcpfs revision | `48b359f59fb58b7d679594d42dadaa205fd2e62c` |
| mcpfs license | Apache-2.0 (`LICENSE`, `NOTICE` present) |

## Completed implementation

- COSM-Relay package, library, binary, local directory, active design documents,
  and operational names use `COSM-Relay`/`cosm-relay`.
- The Dispatcher reports worker PID and connection generation, reconnects a dead
  Codex app-server, and does not replay a task whose external outcome is unknown.
- Missing worker binding transitions an accepted task to `Reconcile/BLOCKED`.
- MCP exposes `status`, `submit`, `get_report`, `ack`, `pause`, `resume`,
  `interrupt`, `cancel`, `reconcile`, `diagnose`, and `get_alerts`.
- mcpfs mount/unmount scripts, systemd user unit, and integration instructions are
  in `scripts/`, `systemd/`, and `MCPFS_INTEGRATION.md`.

## Real execution evidence

- `COSM-RELAY-WAKE-SMOKE-RETRY-001`: accepted, real worker turn
  `01a24b89-9437-7511-88a6-67ef66878db3`, Report `COSM-WAKE-OK`, ACK, then
  `WaitTask`.
- `COSM-RELAY-WORKER-RESTART-001`: test-owned worker PID `3188913` was stopped;
  Dispatcher restored PID `3189039`, connection generation `1 -> 2`, produced
  `COSM-RESTART-OK`, and ACK returned the lane to `WaitTask`.
- `COSM-RELAY-NO-WORKER-PROBE-001`: no worker binding was detected as
  `Reconcile`, `BLOCKED`, `next_expected_action=RECONCILE` without a turn.
- mcpfs FUSE mount exposed the live COSM MCP Catalog. `ls`, `status --help`, JSON
  `status`, JSON `diagnose`, and JSON `get_alerts` succeeded. Live IPC diagnostics
  returned `app_server_alive=true` and a worker PID.

## Verification

- COSM-Relay: `cargo build --locked --release` PASS.
- COSM-Relay: `cargo test --locked` PASS, including the real Codex app-server turn.
- COSM-Relay: `cargo clippy --locked --all-targets -- -D warnings` PASS.
- COSM-Relay: `git diff --check`, shell syntax, and systemd unit verification PASS.
- mcpfs: `cargo build --workspace --locked --release` PASS.
- mcpfs: `cargo test --workspace --locked` PASS; the normal suite reported the
  Linux mount test as ignored.
- mcpfs: `cargo test --locked -p mcpfs-fusefs --test linux_mount -- --ignored` PASS
  (`mounted_filesystem ... ok`).
- mcpfs: `cargo fmt --all -- --check` PASS.
- mcpfs Clippy is NOT PASS at this toolchain: upstream `mcpfs-vfs` has two
  existing `clippy::nonminimal_bool` errors at `vfs/src/lib.rs:423` and `:480`.
  The upstream clone was not modified.

## Remaining limits

- `/mnt/cosm-relay` could not be created by the current user (`Permission denied`);
  the same FUSE path was verified at a user-owned temporary mountpoint. No
  privilege escalation was performed.
- External ChatGPT/Sites supervisor continuity, 100-task loss/duplicate load,
  OS reboot recovery, Goose/local-LLM development, and approval/timeout fault
  injection remain unverified.
- Historical evidence retains old `TUFF-Relay` names for provenance, and
  `TUFF_RELAY_STATE_DIR` remains a compatibility fallback. No commit or push was
  performed; existing unrelated worktree changes remain untouched.
