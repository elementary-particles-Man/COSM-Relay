# COSM-Relay Rev.1 — isolated implementation candidate

This workspace follows COSM-RELAY-DESIGN-002, not the legacy Task/Worker API.
It does not replace the old service or move its state. No production
CLEAR wire specification, credentials, or deployment is included.

## Layout
- relay-core: deterministic endpoint table, logical session and direction/type-specific
  JSON-RPC ID correspondence, send states, RLY1 codec and resource accounting.
- relay-mcp: bounded stdio and SSE framing, raw forwarding helpers.
- relay-clear: per-log FIFO, immutable append operation, CAS, uncertain outcome and
  authenticated adapter boundary, receipt matching before release.
- relay-runtime: asynchronous dedicated bidirectional stdio I/O and raw record
  recording; process launch from an authorized registry entry, separate CLEAR
  drain interface. The runtime is a library, not a configured production daemon.

## Build/test
From this directory: `cargo test --workspace`. Tests cover Linux/Windows portable
core logic, in-process duplex byte forwarding, malformed/oversized messages,
direction/type separation, deterministic state, RLY1 raw preservation, CLEAR
mock CAS, lost ACK, stale/unknown and invalid receipt. These are **test cases,
not a declaration of execution or success**. See CI for actually executed results.

## Protocol/guarantees
The initial implementation targets the stateful MCP initialize/initialized
generation of MCP (2025-06-18). The supplied design uses that lifecycle.
No synthesized tools/capabilities and no Task API. The envelope alone is
interpreted. Methods and string IDs have explicit 4096-byte metadata limits;
IDs are not reused in a connection (bounded by max_ids). On expiry/disconnect
the relay does not retry a tool call. Stdio records retain the LF delimiter;
the JSON parser accepts its whitespace. SSE parser retains wire bytes and
reconstructs event data. The HTTP/1.1 outbound adapter supports a fixed local
TCP destination behind external TLS/authentication, POST/GET/DELETE, session
headers and bounded response chunks. The full inbound Streamable HTTP server,
session mapping and SSE integration with the record/delivery state machine
are **not yet implemented**.

CLEAR is exposed as an adapter trait, not a substitute CLEAR service. Production
IPC, authentication and actual durable confirmation require the approved CLEAR
contract; mock receipts are tests only. The runtime exposes a bounded RAM
queue and separate drain; the candidate caps operation-ID history at 4096 per log and stops the log rather than forget a known operation ID; it does not claim strict process RSS accounting or
power-loss recovery. Any record or send failure remains explicit. No automatic
resending after ambiguous execution. A clean exit requires all pending records
to be confirmed, not merely a successful MCP call.

## Migration
Original main is retained. All changes live in rev1/ on an isolated branch.
The existing NEXT-002 and Observer branches are separate legacy assets; their
Task persistence, worker launch and Chrome observer are not new Relay features.
MCPfs retains its role as an external standard MCP client, not a worker or
authentication authority. No actual mount or deployment is performed here.

## References
- MLA Relay設計/ — six immutable Rev.1 design artifacts, SHA-256 checked.
- MCP stateful transport: https://modelcontextprotocol.io/specification/2025-06-18/basic/transports
- Legacy main: 51d218d8c2c339b719212cc54d0c824d1d14c1a6
- Legacy NEXT: 841d01f6ba42a132672ee46ddb776ce1cec1ef58
- Legacy Observer: 40804bc0afdc6378ad759fe8d47aa673c73b9005
