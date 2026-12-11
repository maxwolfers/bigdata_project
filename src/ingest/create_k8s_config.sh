#!/usr/bin/env bash
# Cree la ConfigMap et le Secret utilises par le Job d'ingestion.
# A lancer dans le terminal du service vscode-pyspark d'Onyxia.
# Les identifiants S3 temporaires sont lus dans les variables AWS_* injectees par Onyxia
# (sur ce cluster, aucun profil ~/.aws n'est cree).
set -euo pipefail

: "${AWS_ACCESS_KEY_ID:?variable absente, redemarrer le service Onyxia}"
: "${AWS_SECRET_ACCESS_KEY:?variable absente}"
: "${AWS_SESSION_TOKEN:?variable absente}"

S3_ENDPOINT_URL="${AWS_ENDPOINT_URL:-https://$AWS_S3_ENDPOINT}"
BUCKET="$KUBERNETES_NAMESPACE"

# Relancable : on supprime les anciennes versions si elles existent
kubectl delete configmap sncf-s3-config --ignore-not-found
kubectl delete secret sncf-s3-credentials --ignore-not-found
kubectl delete job ingest-bronze --ignore-not-found

kubectl create configmap sncf-s3-config \
  --from-literal=AWS_ENDPOINT_URL="$S3_ENDPOINT_URL" \
  --from-literal=AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}" \
  --from-literal=BUCKET="$BUCKET" \
  --from-literal=SOURCE_URL="https://www.data.gouv.fr/api/1/datasets/r/91fe399d-cafa-4e72-8ba3-56d8717fdad4"

# Les identifiants ne sont jamais affiches
kubectl create secret generic sncf-s3-credentials \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=AWS_SESSION_TOKEN="$AWS_SESSION_TOKEN"

echo "ConfigMap et Secret crees pour le bucket $BUCKET (endpoint $S3_ENDPOINT_URL)"
