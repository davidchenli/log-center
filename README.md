# Pub/Sub Log Router & DLQ Operations

本專案負責從 Pub/Sub 訂閱拉取日誌訊息，依條件分流至對應的目標 Pub/Sub Topic，並提供健康檢查端點（`/healthz`）、遙測統計／錯誤記錄，以及 DLQ 抽樣與重播維運腳本。

## 專案與核心元件

- **GCP Project ID:** `gcp-20261001-001`
- **常見 Subscriptions 與 Topics:**
  - 主訂閱：`test-internal-gw-topic-sub`
  - DLQ 訂閱：`test-dlq-sub`
  - 分流目標 Topics：
    - `internal_http_lb_rule` -> `test-internal-gw-topic`
    - `http_load_balancer` -> `test-external-gw-topic`
    - 其他預設比對下游：`test-metric-topic`

### 核心檔案說明

1. **`main.py`**
   - 初始化 `Settings`、`setup_logging`、`PubSubMessageSource`、`AsyncPubSubPublisher` 與 `ProcessMessage`。
   - 啟動背景 Health Check HTTP Server（預設監聽 `PORT=8080`，支援 `/healthz` 與 `/health`）。
   - 啟動 `RouterStats` 心跳執行緒（每 `60` 秒輸出 `router_heartbeat`），並在收到 `SIGINT` / `SIGTERM` 時執行優雅關閉（`app.stop()`、停止心跳與關閉 HTTP server）。
2. **`services/process.py`（`ProcessMessage`）**
   - 檢查 `payload.resource.labels.url_map_name`（小寫化後需以 `gkegw1-` 開頭）與 `payload.resource.type`。
   - 命中分流規則時累加 `stats.inc("matched")` 並透過 `AsyncPubSubPublisher.publish_async()` 發布至目標 Topic；未命中或無效資料則累計 `skipped` 或 `parse_error`，並視情況呼叫 `log_router_error()`。
3. **`sample_dlq.py`**
   - 從 DLQ 訂閱（預設 `test-dlq-sub`）拉取訊息進行抽樣檢視，支援 `--limit`、`--max-chars` 與 `--ack`（預設僅檢視不 ACK，避免誤刪可重播訊息）。
4. **`replay_to_layer1.py`**
   - 分批從 DLQ 訂閱拉取訊息並重播回目標 Topic，預設 `--dry-run`（僅預覽並短暫延長 `ack_deadline`），確認無誤後可改用 `--no-dry-run` 實際發布並 ACK。

> **注意：** `replay_to_layer1.py` 目前在 `main()` 中使用 `args.layer1_topic`（`publisher.topic_path(args.project_id, args.layer1_topic)`），但 `parse_args()` 定義的是 `--main-topic`（`args.main_topic`）。執行前請先將 `args.layer1_topic` 統一改為 `args.main_topic`（或補上 `--layer1-topic` 參數），避免 `AttributeError`。

---

## 本機環境與執行方式

### 1. 安裝相依套件與設定憑證

```bash
pip install -r requirements.txt

export GCP_PROJECT_ID="gcp-20261001-001"
export MAIN_SUBSCRIPTION="test-internal-gw-topic-sub"
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/service-account-key.json"
```

### 2. 啟動路由主程式

```bash
python main.py
```

驗證 Health Check 端點：

```bash
curl -i http://127.0.0.1:8080/healthz
```

- 正常服務中：HTTP `200`，回傳 `{"status": "ok", "ready": true, "stopping": false}`。
- 停止中或未就緒：HTTP `503`，回傳 `{"status": "unhealthy", ...}`。

---

## DLQ 抽樣與重播操作

### 1. 抽樣檢視 DLQ 訊息（預設不 ACK）

```bash
python sample_dlq.py \
  --project-id gcp-20261001-001 \
  --subscription test-dlq-sub \
  --limit 5 \
  --max-chars 1200
```

若確認某批訊息為無法修復的毒藥訊息且要丟棄，可加上 `--ack`：

```bash
python sample_dlq.py \
  --project-id gcp-20261001-001 \
  --subscription test-dlq-sub \
  --limit 5 \
  --ack
```

### 2. 分批重播（先 Dry-Run，再正式執行）

```bash
# 1. Dry-run 預覽
python replay_to_layer1.py \
  --project-id gcp-20261001-001 \
  --dlq-subscription test-dlq-sub \
  --main-topic <TARGET_OR_LAYER1_TOPIC> \
  --batch-size 50 \
  --max-batches 10 \
  --dry-run

# 2. 確認無誤後正式重播並 ACK 已成功發布的訊息
python replay_to_layer1.py \
  --project-id gcp-20261001-001 \
  --dlq-subscription test-dlq-sub \
  --main-topic <TARGET_OR_LAYER1_TOPIC> \
  --batch-size 50 \
  --max-batches 10 \
  --no-dry-run
```

---

## Docker 建置與 Cloud Run 部署

### 1. 建立並推送映像檔

```bash
PROJECT_ID="gcp-20261001-001"
REGION="asia-east1"
SERVICE_NAME="pubsub-router"
IMAGE_URI="${REGION}-docker.pkg.dev/${PROJECT_ID}/router-repo/${SERVICE_NAME}:latest"

docker build --platform linux/amd64 -t "${IMAGE_URI}" .
docker push "${IMAGE_URI}"
```

### 2. 部署至 Cloud Run

因為本服務為背景持續拉取 Pub/Sub 訊息的長駐工作負載，建議設定 `--no-cpu-throttling` 與 `--min-instances=1`：

```bash
gcloud run deploy "${SERVICE_NAME}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --image="${IMAGE_URI}" \
  --no-allow-unauthenticated \
  --no-cpu-throttling \
  --min-instances=1 \
  --max-instances=3 \
  --memory=1Gi \
  --cpu=1
```

### 3. 常見權限（IAM）檢查

執行服務的 Service Account 需具備：

- 消費來源訂閱：`roles/pubsub.subscriber`（需包含 `pubsub.subscriptions.consume`）
- 發布至目標 Topic：`roles/pubsub.publisher`
- 寫入 Cloud Logging：`roles/logging.logWriter`