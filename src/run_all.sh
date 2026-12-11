#!/usr/bin/env bash
# Lance tout le pipeline : bronze (Job K8s), silver/gold (dbt), verification (PySpark).
# Usage : bash src/run_all.sh   (depuis le terminal vscode-pyspark d'Onyxia)
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BUCKET="${KUBERNETES_NAMESPACE:?KUBERNETES_NAMESPACE non defini}"

echo "==> 0/5 Dependances Python"
pip install -q -r "$ROOT/requirements.txt"

echo "==> 1/5 Bucket S3 s3://$BUCKET"
if aws s3api head-bucket --bucket "$BUCKET" 2>/dev/null; then
  echo "    bucket deja present"
else
  aws s3 mb "s3://$BUCKET"
  echo "    bucket cree"
fi

echo "==> 2/5 Configuration Kubernetes (ConfigMap + Secret)"
bash "$ROOT/src/ingest/create_k8s_config.sh"

echo "==> 3/5 Bronze : Job ingest-bronze"
kubectl delete job ingest-bronze --ignore-not-found
kubectl apply -f "$ROOT/k8s/job-ingest-bronze.yaml"
kubectl wait --for=condition=complete job/ingest-bronze --timeout=180s
kubectl logs job/ingest-bronze

echo "==> 4/5 Silver et gold : dbt build"
(cd "$ROOT/src/dbt_sncf" && dbt build --profiles-dir .)

echo "==> 5/5 Verification PySpark"
python "$ROOT/src/verify/verify_spark.py"

echo "==> Pipeline termine."
