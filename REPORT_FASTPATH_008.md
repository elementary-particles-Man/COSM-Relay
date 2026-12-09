# COSM-Relay Fastpath-008 完了報告書

## 1. 概要
- **Work ID**: `COSM-RELAY-FASTPATH-008`
- **目的**: 既存 ChatGPT Plus 監督会話から隔離 PoC レーンへの実接続（status 専用）の最短成立
- **Git HEAD**: `92050755dc06556821d782be70f8587a1f36bb3e`（正本差分ゼロ）
- **状態**: **H1〜H6 全工程 PASS（待受成立・停止条件到達）**

---

## 2. 構成とセキュリティ境界の実装
1. **Relay デーモン本体 (PID: `1078075`)**:
   - 待受: `127.0.0.1:18888`（外部直接公開禁止）
   - レーン: `poc-fastpath-007` (Phase: `WaitTask`)
   - 試験スレッド: `01a20de6-d7d3-71e2-af86-fff5791dd860`
2. **Status 専用中継プロキシ (PID: `1078421`)**:
   - 待受: `127.0.0.1:18889`
   - セキュリティ境界:
     - `GET /status?lane_id=poc-fastpath-007` のみ許可。
     - 誤レーン指定は `403 Forbidden`。
     - 全ての write 要求 (`POST /submit` 等) は `405 Method Not Allowed` で物理遮断。
     - 無認証・誤認証は `401 Unauthorized`。
3. **Cloudflare Quick Tunnel (PID: `1078595`)**:
   - 接続先: `http://127.0.0.1:18889`（中継プロキシのみ）
   - 公開 URL: `https://multiple-windsor-autos-hereby.trycloudflare.com`

---

## 3. 実機 HTTPS セキュリティ検証結果
外部 HTTPS トンネル経由で実際に以下のテストを実施し、全件 PASS を確認しました：
- **正常系**: `GET /status?lane_id=poc-fastpath-007` (with Bearer token) -> **HTTP 200 OK (`phase: WaitTask`)**
- **無認証遮断**: トークンなし -> **HTTP 401**
- **誤認証遮断**: 不正トークン -> **HTTP 401**
- **誤レーン遮断**: `lane_id=wrong-lane` -> **HTTP 403**
- **Write 操作遮断**: `POST /submit` -> **HTTP 405**

---

## 4. 停止条件 & 人間側に残された操作（4 ステップ）
外部 status 待受および Sites 用プロンプトが確定したため、停止条件に基づき停止します。

1. **Sites 呼出し**:
   ChatGPT 会話で以下を送信：
   ```text
   @Sites Create a new site named "COSM-Relay-Status-Bridge"
   ```
2. **プロンプト適用**:
   [`SITE_PROMPT_STATUS_ONLY.txt`](file:///mnt/thpdoc/Develop/TUFF-Relay/SITE_PROMPT_STATUS_ONLY.txt) の内容をそのまま貼り付けます。
3. **ローカル シークレットの取得 & 設定**:
   ローカルターミナルで以下のコマンドを実行し、表示されたトークンを Site の設定欄（`RELAY_AUTH_TOKEN`）に直接入力してください（会話・チャット上には出力しないでください）：
   ```bash
   cat /tmp/cosm-poc-fastpath-007/relay_token.secret
   ```
4. **Plugin 公開 & 実行**:
   **Personal** Plugin として公開し、監督会話で Plugin を有効化して `status(lane_id="poc-fastpath-007")` を実行してください。

---

## 5. 緊急停止・セッション終了コマンド
検証終了後、または停止したい場合はローカルターミナルで以下を実行すると全プロセスが終了します：
```bash
kill $(cat /tmp/cosm-poc-fastpath-007/tunnel.pid /tmp/cosm-poc-fastpath-007/proxy.pid /tmp/cosm-poc-fastpath-007/daemon.pid) 2>/dev/null
```
