# Relay Observer P0 — 2026-12-15 JST

Status: PARTIAL / NOT_RUN (source committed, no local compilation or actual connection test).

Base: cef7de5cd10c9540ed0fcabf4a286a616ac21c41 (NEXT-002).
New executable: src/bin/cosm-relay-observer.rs.
Existing Relay delivery, worker runtime, branches, and mcpfs checkout are unchanged.
CSE and CLEAR key ownership are deferred explicitly by ADMIN.

## Implementation

- Local long-lived Unix socket daemon; separate stdio MCP frontend usable by multiple local clients.
- Opt-in discover/register. Keeps PID claim, observed Linux boot ID and process start time, actor attributes, requested communication preferences. PID observation is not caller authentication; per-registration random capability is separate.
- Records participant-supplied user prompts, inter-actor messages, task delegation and reports. The observer does not independently capture WebUI prompts, dispatch tasks, or establish the authenticity of reported content.
- Periodic watchdog: 60-second scan; after 120 seconds without fresh observation/report, queue one status request; after a further 120 seconds without reply, queue an abnormal-state notice to task owners. A fresh report clears the outstanding probe condition. Input-required is not treated as failure. An unconfirmed task is not asserted to be executing.
- Completed, failed, cancelled and input-required reports queue notices. Authorized callers retrieve tasks and reports via MCP. Notice ID and task identity are kept; acknowledgements are separate from execution.
- Append-only numbered local JSON event files, atomic no-overwrite publication, file and directory sync, replay after restart. The daemon stops on commit failure. These are development records only: no encryption, no independent CLEAR authority, no cryptographic tamper resistance. Do not use for real sensitive prompts until the storage boundary is ready.
- Unit tests for duplicate task submission, terminal-state immutability, caller authorization, watchdog escalation and replay. Written, not executed.

## Local build and isolated trial (not executed)

Use existing project checkout in a separate worktree. No new dependency was added.
```sh
cargo test --locked --bin cosm-relay-observer
cargo build --locked --release --bin cosm-relay-observer
install -d -m 700 "$HOME/.local/state/cosm-relay-observer-test"
target/release/cosm-relay-observer serve "$HOME/.local/state/cosm-relay-observer-test"
```

In a separate local process, the existing mcpfs binary may mount the observer's MCP tools. Use a new empty permitted mount directory, not the current Relay mount:
```sh
install -d -m 700 "$HOME/.local/state/cosm-relay-observer-mount"
/mnt/thpdoc/dev_support/mcpfs/target/release/mcpfs-fusefs mount stdio:// \
  "$HOME/.local/state/cosm-relay-observer-mount" -- \
  "$PWD/target/release/cosm-relay-observer" mcp "$HOME/.local/state/cosm-relay-observer-test"
```

MCP registration returns a capability: treat it as sensitive, do not paste into public chats or commit it. State directory is owner-only, not a security boundary against other processes running as the same OS user. The daemon uses the 2024-11-05 stdio MCP protocol used by the existing Relay. Compatibility with the pinned mcpfs and modern Tasks Extension is not yet tested or claimed.

## Not completed

- OS-level advertisement to already running processes; discover currently requires an opted-in caller.
- Automatic integration of actual existing Relay/mcpfs task submissions into observer records, and real user-prompt capture.
- Verified origin identity through OS/adapter boundary (PID is presently a claim with observed identity).
- Active notification delivery to registered endpoints (inbox implemented; OS/browser adapters, focus/paste/send, and existing Codex queue integration remain).
- Native 2026 MCP Tasks Extension / rmcp compatibility.
- Rebind/recovery of terminated callers, stale socket recovery, load testing, retention and clock discontinuities.
- CSE/CLEAR: intentionally deferred. Do not treat private plaintext development journal as CLEAR.
- Local compilation, tests, mcpfs mount, actual WebUI or Worker execution, deployment: NOT_RUN.

The existing external fixed-lane Bridge returned HTTP 530 at 2026-12-15 07:10:42 JST. No task submitted through it. This environment has no Cargo/rustc, no local COSM checkout, and direct GitHub clone failed DNS. Source changes were committed through the connected GitHub interface in an isolated branch. No merge, deployment, or pass claim.
