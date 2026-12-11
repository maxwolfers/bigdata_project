#!/usr/bin/env bash
# Cree la ConfigMap et le Secret utilises par le Job d'ingestion.
# A lancer dans le terminal du service vscode-pyspark d'Onyxia.
set -euo pipefail

S3_ENDPOINT_URL=$(aws configure get endpoint_url --profile 'default' || echo "https://$AWS_S3_ENDPOINT")
BUCKET="$KUBERNETES_NAMESPACE"

# Relancable : on supprime les anciennes versions si elles existent
kubectl delete configmap sncf-s3-config --ignore-not-found
kubectl delete secret sncf-s3-credentials --ignore-not-found

kubectl create configmap sncf-s3-config \
  --from-literal=AWS_ENDPOINT_URL="$S3_ENDPOINT_URL" \
  --from-literal=AWS_DEFAULT_REGION="$(aws configure get region --profile 'default')" \
  --from-literal=BUCKET="$BUCKET" \
  --from-literal=SOURCE_URL="https://www.data.gouv.fr/api/1/datasets/r/91fe399d-cafa-4e72-8ba3-56d8717fdad4"

# Les identifiants ne sont jamais affiches
aws configure export-credentials --profile 'default' --format env-no-export \
  | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > /tmp/s3.env
kubectl create secret generic sncf-s3-credentials --from-env-file=/tmp/s3.env
rm -f /tmp/s3.env

echo "ConfigMap et Secret crees pour le bucket $BUCKET"
