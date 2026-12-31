# BRG-ECO 向け COSM-Relay サービス所在台帳 API 契約書

- **対象要求**: `BRG-ECO-RELAY-REQ-001` (`COSM-RELAY-IMPLEMENT-005 最終追補`)
- **MCP エンドポイント**: `http://<LAN_IP>:18100/mcp`（Streamable HTTP, MCP `2025-03-26`）
- **ヘルスチェック**: `GET`/`HEAD http://<LAN_IP>:18100/health` または `/healthz`（認証不要・読取専用）
- **管理原則**: 揮発性・有界、LAN性善説維持、独自永続DBなし、`Registered` != `Reachable` (`reachability: "unverified"`)

---

## 0. ヘルスチェック仕様（`GET`/`HEAD /health`, `/healthz`）

- Relay 自身のバージョンは `CARGO_PKG_VERSION` から取得します。
- LangP 仕様情報は `cosm_langp` 正本定数（`FRAME_HEADER_LEN`, `F_CONT`, `F_LAST`, `F_ENC`）を参照します。正本に存在しない仕様公開機構は Lang 開発側への後続要求とし、Relay 独自の仕様管理機構は作成しません。
- Health 応答は生存・構成・通信仕様の通知であり、**外部サービスの到達性保証ではありません**（`reachability_note: "liveness_and_spec_only"`）。

実取得例（`service_directory.enabled = true`）:
```json
{
  "clear_configured": false,
  "langp": {
    "flags": { "F_CONT": 128, "F_ENC": 1, "F_LAST": 64 },
    "header_len": 4,
    "max_frame_bytes": 65539,
    "version": "phase0",
    "wire_format": "TOKEN:u8 | FLAGS:u8 | LEN:u16be | PAYLOAD"
  },
  "mcp_endpoint": "/mcp",
  "mcp_protocol_version": "2025-03-26",
  "mla_tmpfs_enabled": true,
  "ok": true,
  "profile": "lan",
  "reachability_note": "liveness_and_spec_only",
  "relay_instance_id": "relay-1099205-18f66e9fcd07f8dc",
  "service": "cosm-relay",
  "service_directory_enabled": true,
  "version": "0.2.0"
}
```

---

## 1. 利用区分

| 利用主体 | 利用可能ツール | 権限 |
|---|---|---|
| **Chrome アドオン / 照会クライアント** | `relay_service_resolve`, `relay_service_list`, `relay_service_changes` | 読取専用（資格不要） |
| **サービス登録元（MLA Quick Tunnel 起動管理等）** | `relay_service_register`, `relay_service_update` | 管理操作（サービス別 `principal` + 別ファイル資格必須） |

---

## 2. 5 ツール正式 `inputSchema`（実 Release バイナリ `tools/list` 採取値）

```json
[
  {
    "description": "Register a volatile service location in the bounded Service Directory (requires authorized principal and credential).",
    "inputSchema": {
      "properties": {
        "boot_generation": {
          "minimum": 1,
          "type": "integer"
        },
        "credential": {
          "type": "string"
        },
        "expected_relay_instance_id": {
          "type": "string"
        },
        "fingerprint": {
          "type": "string"
        },
        "instance_label": {
          "type": "string"
        },
        "principal": {
          "type": "string"
        },
        "scope": {
          "enum": [
            "lan_direct",
            "public_https"
          ],
          "type": "string"
        },
        "service_id": {
          "type": "string"
        },
        "source_generation": {
          "minimum": 1,
          "type": "integer"
        },
        "transport": {
          "type": "string"
        },
        "ttl_secs": {
          "minimum": 1,
          "type": "integer"
        },
        "url": {
          "type": "string"
        }
      },
      "required": [
        "service_id",
        "url",
        "principal",
        "credential",
        "source_generation",
        "expected_relay_instance_id"
      ],
      "type": "object"
    },
    "name": "relay_service_register"
  },
  {
    "description": "Update an existing service location with monotonic (boot_generation, source_generation).",
    "inputSchema": {
      "properties": {
        "boot_generation": {
          "minimum": 1,
          "type": "integer"
        },
        "credential": {
          "type": "string"
        },
        "expected_relay_instance_id": {
          "type": "string"
        },
        "fingerprint": {
          "type": "string"
        },
        "instance_label": {
          "type": "string"
        },
        "principal": {
          "type": "string"
        },
        "scope": {
          "enum": [
            "lan_direct",
            "public_https"
          ],
          "type": "string"
        },
        "service_id": {
          "type": "string"
        },
        "source_generation": {
          "minimum": 1,
          "type": "integer"
        },
        "transport": {
          "type": "string"
        },
        "ttl_secs": {
          "minimum": 1,
          "type": "integer"
        },
        "url": {
          "type": "string"
        }
      },
      "required": [
        "service_id",
        "url",
        "principal",
        "credential",
        "source_generation",
        "expected_relay_instance_id"
      ],
      "type": "object"
    },
    "name": "relay_service_update"
  },
  {
    "description": "Resolve a logical service ID from the volatile Service Directory (Registered != Reachable).",
    "inputSchema": {
      "properties": {
        "scope": {
          "enum": [
            "lan_direct",
            "public_https"
          ],
          "type": "string"
        },
        "service_id": {
          "type": "string"
        }
      },
      "required": [
        "service_id"
      ],
      "type": "object"
    },
    "name": "relay_service_resolve"
  },
  {
    "description": "List all service records in the volatile Service Directory.",
    "inputSchema": {
      "properties": {},
      "type": "object"
    },
    "name": "relay_service_list"
  },
  {
    "description": "Retrieve Service Directory changes strictly after since_generation.",
    "inputSchema": {
      "properties": {
        "relay_instance_id": {
          "type": "string"
        },
        "since_generation": {
          "minimum": 0,
          "type": "integer"
        }
      },
      "required": [
        "relay_instance_id",
        "since_generation"
      ],
      "type": "object"
    },
    "name": "relay_service_changes"
  }
]
```

---

## 3. 正常応答の実取得例（実 Release バイナリ `tools/call` 採取値）

### 3.1 `relay_service_register`
```json
{
  "idempotent": false,
  "ok": true,
  "record": {
    "boot_generation": 1,
    "expires_at_unix_ms": 1798746402192,
    "fingerprint": "sha256:example-fp",
    "instance_label": "mla-sim-1",
    "owner_principal": "mla-launcher",
    "reachability": "unverified",
    "relay_generation": 1,
    "scope": "public_https",
    "service_id": "MLA",
    "source_generation": 1,
    "status": "registered",
    "transport": "streamable_http",
    "updated_at_unix_ms": 1798746342192,
    "url": "https://mock-1.trycloudflare.com/mcp"
  },
  "relay_instance_id": "relay-1093732-18f66e449c5a9ece"
}
```

### 3.2 `relay_service_update`（URL 不変時の `source_generation` 更新による TTL 延長）
```json
{
  "idempotent": false,
  "ok": true,
  "record": {
    "boot_generation": 1,
    "expires_at_unix_ms": 1798746402273,
    "fingerprint": "sha256:example-fp",
    "instance_label": "mla-sim-1",
    "owner_principal": "mla-launcher",
    "reachability": "unverified",
    "relay_generation": 2,
    "scope": "public_https",
    "service_id": "MLA",
    "source_generation": 2,
    "status": "registered",
    "transport": "streamable_http",
    "updated_at_unix_ms": 1798746342273,
    "url": "https://mock-1.trycloudflare.com/mcp"
  },
  "relay_instance_id": "relay-1093732-18f66e449c5a9ece"
}
```

### 3.3 `relay_service_resolve`
```json
{
  "endpoints": [
    {
      "boot_generation": 1,
      "expires_at_unix_ms": 1798746402275,
      "owner_principal": "mla-launcher",
      "reachability": "unverified",
      "relay_generation": 5,
      "scope": "public_https",
      "service_id": "MLA",
      "source_generation": 5,
      "status": "registered",
      "transport": "streamable_http",
      "updated_at_unix_ms": 1798746342275,
      "url": "https://mock-5.trycloudflare.com/mcp"
    }
  ],
  "ok": true,
  "reachability": "unverified",
  "relay_instance_id": "relay-1093732-18f66e449c5a9ece",
  "service_id": "MLA",
  "status": "registered"
}
```

### 3.4 `relay_service_list`（一覧と受理世代は同一スナップショット）
```json
{
  "ok": true,
  "relay_generation": 5,
  "relay_instance_id": "relay-1093732-18f66e449c5a9ece",
  "services": [
    {
      "boot_generation": 1,
      "expires_at_unix_ms": 1798746402275,
      "owner_principal": "mla-launcher",
      "reachability": "unverified",
      "relay_generation": 5,
      "scope": "public_https",
      "service_id": "MLA",
      "source_generation": 5,
      "status": "registered",
      "transport": "streamable_http",
      "updated_at_unix_ms": 1798746342275,
      "url": "https://mock-5.trycloudflare.com/mcp"
    }
  ]
}
```

### 3.5 `relay_service_changes`（差分保持範囲内）
```json
{
  "changes": [
    {
      "action": "update",
      "boot_generation": 1,
      "relay_generation": 3,
      "scope": "public_https",
      "service_id": "MLA",
      "source_generation": 3,
      "status": "registered",
      "updated_at_unix_ms": 1798746342274
    },
    {
      "action": "update",
      "boot_generation": 1,
      "relay_generation": 4,
      "scope": "public_https",
      "service_id": "MLA",
      "source_generation": 4,
      "status": "registered",
      "updated_at_unix_ms": 1798746342274
    },
    {
      "action": "update",
      "boot_generation": 1,
      "relay_generation": 5,
      "scope": "public_https",
      "service_id": "MLA",
      "source_generation": 5,
      "status": "registered",
      "updated_at_unix_ms": 1798746342275
    }
  ],
  "current_relay_generation": 5,
  "full_resync_required": false,
  "ok": true,
  "oldest_available_base_generation": 2,
  "relay_instance_id": "relay-1093732-18f66e449c5a9ece",
  "resync_reason": null,
  "since_generation": 2
}
```

---

## 4. 異常応答・再同期要求の実取得例

### 4.1 差分保持範囲超過 (`generation_evicted`)
```json
{
  "changes": [],
  "current_relay_generation": 5,
  "full_resync_required": true,
  "ok": true,
  "oldest_available_base_generation": 2,
  "relay_instance_id": "relay-1093732-18f66e449c5a9ece",
  "resync_reason": "generation_evicted",
  "since_generation": 1
}
```

### 4.2 Relay 再起動後の旧インスタンス指定 (`instance_mismatch`)
```json
{
  "changes": [],
  "current_relay_generation": 0,
  "full_resync_required": true,
  "ok": true,
  "oldest_available_base_generation": 0,
  "relay_instance_id": "relay-1093750-18f66e44a47dea11",
  "resync_reason": "instance_mismatch",
  "since_generation": 0
}
```

### 4.3 旧インスタンス向け／欠落の登録通知 (`relay_instance_mismatch` / `missing_expected_relay_instance_id`)
- `expected_relay_instance_id` は `relay_service_register` / `relay_service_update` の**必須引数**です。
- 欠落または空文字の場合:
```json
{
  "error": "missing_expected_relay_instance_id",
  "ok": false,
  "relay_instance_id": "relay-1099205-18f66e9fcd07f8dc"
}
```
```json
{
  "error": "relay_instance_mismatch",
  "ok": false,
  "relay_instance_id": "relay-1093750-18f66e44a47dea11"
}
```

### 4.4 URL 検証拒否 (`url_query_forbidden` / `url_fragment_forbidden`)
```json
{
  "error": "url_query_forbidden",
  "ok": false
}
```
```json
{
  "error": "url_fragment_forbidden",
  "ok": false
}
```

---

## 5. 運用契約・手順

### 5.1 差分取得・全件再取得手順（Chrome アドオン）
1. 初回起動時は `relay_service_list` でスナップショット（`relay_instance_id`, `relay_generation`, `services`）を取得・保存。
2. 以降は `relay_service_changes({ "relay_instance_id": saved_inst, "since_generation": saved_gen })` を呼び出す（両引数必須。欠落・型不正は拒否される）。
3. 応答の `full_resync_required == true`（`instance_mismatch` / `generation_evicted` / `future_generation`）の場合は空差分とみなさず、**必ず `relay_service_list` で全件再取得**し、`relay_instance_id` と `relay_generation` を置き換える。
4. 応答の `full_resync_required == false`（通常差分取得）の場合:
   - `changes` に含まれる各変更対象（`service_id`, `scope`）について `relay_service_resolve` を呼び出し、最新の所在レコードを取得する。
   - 取得結果を用いてローカルキャッシュを更新する（`expires_at_unix_ms` や `reachability: "unverified"` も保持する）。
   - 対象サービスのキャッシュ更新がすべて成功した後にのみ、保持している受理世代（`since_generation`）を応答の `current_relay_generation` へ進める（途中失敗時は世代を進めず次回再取得する）。

### 5.2 TTL 失効判定手順（Chrome アドオン）
- TTL 失効は照会時に判定され、Relay の差分世代（`relay_generation`）を進めない。
- したがってクライアントは `relay_service_changes` だけでなく、保持中の各レコードの `expires_at_unix_ms` を現在時刻と比較して失効判定を行う。

### 5.3 接続スコープ選択情報
- `lan_direct`: 同一 LAN 内直接接続（`http://` / `https://` 許可）。
- `public_https`: 公開 HTTPS 接続（Quick Tunnel 等、`https://` 必須）。
- 同一サービスの複数所在は `(service_id, scope)` で分離管理される。Relay は到達性や本人性を保証しない（`reachability: "unverified"`）。

### 5.4 登録元の定期更新・世代管理・Relay 再起動時の再同期手順
1. 起動時に `relay_service_list`（または `resolve`）で現在の `relay_instance_id` を取得する。
2. URL が変化しなくても、有効期限（`expires_at_unix_ms`）到達前に `source_generation` を 1 増やし、`expected_relay_instance_id` を添えて `relay_service_update` を送る（同一世代の冪等再送は TTL を延長しない）。
3. `relay_instance_mismatch` が返った場合（Relay 再起動を検知した場合）、新 `relay_instance_id` に対して `relay_service_register` で再登録する。
4. 登録元プロセスが再起動した場合は `boot_generation` を増やし、旧起動世代の遅延通知を `stale_generation` として確実に排除する。
5. Quick Tunnel 起動管理機構からの登録例（`tools/call` args）:
```json
{
  "service_id": "MLA",
  "scope": "public_https",
  "url": "https://<current-tunnel>.trycloudflare.com/mcp",
  "transport": "streamable_http",
  "principal": "mla-launcher",
  "credential": "<read-from-protected-file>",
  "boot_generation": 1,
  "source_generation": 1,
  "ttl_secs": 300,
  "expected_relay_instance_id": "<relay_instance_id>"
}
```
