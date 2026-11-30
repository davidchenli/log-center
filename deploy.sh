PROJECT_ID="gcp-20261001-001"
REGION="asia-east1"
SERVICE_NAME="pubsub-router"
IMAGE_URI="${REGION}-docker.pkg.dev/${PROJECT_ID}/common/${SERVICE_NAME}:latest"

# 1. 建置映像檔（若本機為 Apple Silicon M1/M2/M3，Cloud Run 需要 linux/amd64）
docker build --platform linux/amd64 -t "${IMAGE_URI}" .
# 1. 登入 Artifact Registry（若尚未建立 repo，先建一次）
gcloud auth configure-docker "${REGION}-docker.pkg.dev"

# 2. 推送映像檔
docker push "${IMAGE_URI}"

# 3. 部署至 Cloud Run（設定所需環境變數與 Service Account）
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