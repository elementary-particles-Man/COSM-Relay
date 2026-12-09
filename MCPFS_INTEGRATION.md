# COSM-Relay mcpfs 統合

## 境界

参照 upstream は `/mnt/thpdoc/dev_support/mcpfs` に保持する。取得時点の
Commit は `48b359f59fb58b7d679594d42dadaa205fd2e62c`、License は Apache-2.0
である。upstream のソースは変更しない。

mcpfs は MCP Catalog を Unix 型の読み取り専用 filesystem として公開する。
`tools/*` の実行は MCP Server 側の副作用を発生させ得るため、filesystem の
read-only 性を Tool 権限の read-only 性と解釈してはならない。長時間 Task は
`submit` で受付・永続化だけを短時間に行い、実行結果は `status` と
`get_report` で照会する。

## 構成

```text
mcpfs-fusefs (read-only FUSE mount)
        │ stdio MCP
        ▼
cosm-relay mcp-server --lane <lane>
        │ Unix IPC (same COSM_RELAY_STATE_DIR when daemon is running)
        ▼
COSM-Relay daemon / journal / Dispatcher / Codex worker
```

`mcp-server` は同じ state directory の常駐 daemon があれば lane IPC を優先し、
接続できない場合は自身の local adapter に退避する。実運用では daemon と
mcpfs の state directory、lane ID、binding epoch を一致させる。

## 準備と Mount

upstream 側で次を実行する（参照 clone は変更しない）。

```bash
cd /mnt/thpdoc/dev_support/mcpfs
cargo build --workspace --locked --release
```

COSM-Relay を release build した後、`/mnt/cosm-relay` を権限のある運用員が
作成し、daemon の state directory を指定して Mount する。Token は HTTP/MCP
の引数へ渡さず、daemon の既存環境変数・認証境界に保持する。

```bash
export COSM_RELAY_STATE_DIR=/tmp/cosm-poc-fastpath-007
export COSM_RELAY_LANE_ID=poc-fastpath-007
export COSM_RELAY_MOUNTPOINT=/mnt/cosm-relay
scripts/mcpfs-mount
```

常駐 daemon の自動起動・異常終了後の再起動には、同梱の
`systemd/cosm-relay.service` をユーザー unit として配置する。unit の
`EnvironmentFile` に Secret を記録する場合も、ファイル権限を運用環境の
既存ポリシーに従わせ、Git・ログ・Task本文へ出さない。enable/start は運用員の
明示操作で行い、このリポジトリの試験では実行しない。

```bash
mkdir -p "$HOME/.config/systemd/user"
cp systemd/cosm-relay.service "$HOME/.config/systemd/user/cosm-relay.service"
systemctl --user daemon-reload
systemctl --user enable --now cosm-relay.service
```

マウント不能時は既存の直接 MCP 経路を後方退避路として使い、mcpfs 停止を
Task 未実行の証拠とは扱わない。

## 探索・Schema・呼出し

```bash
ls "$COSM_RELAY_MOUNTPOINT"
"$COSM_RELAY_MOUNTPOINT/tools/status" --help
printf '%s\n' '{"lane_id":"poc-fastpath-007"}' \
  | "$COSM_RELAY_MOUNTPOINT/tools/status"
printf '%s\n' '{"lane_id":"poc-fastpath-007"}' \
  | "$COSM_RELAY_MOUNTPOINT/tools/get_report"
```

`submit`、`ack` は副作用を持つ。Task ID と Report ID を保存済み状態と照合し、
Timeout 後に同じ副作用 Tool を盲目的に再実行しない。結果不明時は既存の
`reconcile` 経路で照合する。

## Unmount と後方退避

```bash
scripts/mcpfs-unmount "$COSM_RELAY_MOUNTPOINT"
```

Mount 障害、MCP 接続障害、Dispatcher/Worker 障害は別々に記録する。直接 MCP
経路で `status`、`get_report`、`ack` を行う場合も同じ lane の認証・冪等性・
ACK 契約を維持し、別 Task ID で再送しない。

## 検証記録

取得・Build・通常 Test・fmt は upstream で合格した。現行 Rust toolchain の
`cargo clippy --workspace --all-targets --locked -- -D warnings` は upstream
`mcpfs-vfs` の既存 `nonminimal_bool` 2件で終了コード101となったため、参照
ソースを変更せず未合格として扱う。FUSE 実機はユーザー権限の一時 Mount point
で `ls`、`status --help`、JSON `status`、JSON `get_report` まで確認した。
提案パス `/mnt/cosm-relay` はこのホストで作成権限がなく、未実施である。
