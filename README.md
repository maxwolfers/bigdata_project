# Regularite des TGV par liaison (2018-2026)

## Authors
- WOLFERS Max
- GRISLAIN Thomas

## Prerequisites
- Compte Onyxia avec un service `vscode-pyspark` (cpu 4000m, memory 4000Mi), role Kubernetes admin active
- Bucket S3 personnel `user-m-wolfers-ece` (cree par Onyxia)
- `kubectl`, `aws` CLI, `uv` (deja presents dans le service vscode-pyspark)

## Dataset
- Nom : Regularite mensuelle TGV par liaisons (AQST), SNCF Voyageurs
- URL : https://www.data.gouv.fr/datasets/regularite-mensuelle-tgv-par-liaisons
- Fichier : https://www.data.gouv.fr/api/1/datasets/r/91fe399d-cafa-4e72-8ba3-56d8717fdad4
- Licence : ODbL
- Date de telechargement : 2026-12-11
- Taille : 2,8 Mo (12 907 lignes, 26 colonnes, CSV separe par `;`)

## Problem statement
Entre 2018 et 2026, quelles liaisons TGV ont le taux de retard a l'arrivee le plus eleve ?
Pour chacune, quelle cause de retard domine ?

## S3 paths
- Raw : `s3://user-m-wolfers-ece/bronze/sncf/regularite-mensuelle-tgv-aqst.csv`
- Processed : `s3://user-m-wolfers-ece/silver/sncf/` et `s3://user-m-wolfers-ece/gold/sncf/`

## Reproduction
A completer au fil des etapes.

```bash
# 1. Ingestion bronze (Job Kubernetes)
cd bigdata_project
bash src/ingest/create_k8s_config.sh
kubectl apply -f k8s/job-ingest-bronze.yaml
kubectl logs -f job/ingest-bronze
```
