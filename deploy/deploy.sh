#!/usr/bin/env bash
# Build, push, migrate, roll out. Usage: deploy/deploy.sh PROJECT_ID PROVIDER_URL [REGION]
set -euo pipefail
PROJECT=$1; PROVIDER_URL=$2; REGION=${3:-europe-west1}
TAG=$(git rev-parse --short HEAD)
IMAGE="$REGION-docker.pkg.dev/$PROJECT/emailcamp/app:$TAG"
cd "$(dirname "$0")/.."

gcloud auth configure-docker "$REGION-docker.pkg.dev" --quiet
docker build --platform linux/amd64 -t "$IMAGE" .
docker push "$IMAGE"

cd deploy/terraform
terraform init -input=false
# 1. infrastructure + migration job with the new image
terraform apply -input=false -auto-approve -var project_id="$PROJECT" -var region="$REGION" \
  -var image="$IMAGE" -var provider_url="$PROVIDER_URL" -target=google_cloud_run_v2_job.migrate
# 2. migrate (idempotent, advisory-locked)
gcloud run jobs execute emailcamp-migrate --region "$REGION" --project "$PROJECT" --wait
# 3. roll out services
terraform apply -input=false -auto-approve -var project_id="$PROJECT" -var region="$REGION" \
  -var image="$IMAGE" -var provider_url="$PROVIDER_URL"
