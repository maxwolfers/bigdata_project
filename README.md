# Regularite des TGV par liaison (2018-2026)

## Authors
- WOLFERS Max
- GRISLAIN Thomas

## Prerequisites
- Compte Onyxia avec un service `vscode-pyspark` (cpu 3000m, memory 3000Mi), role Kubernetes admin active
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
Toutes les commandes se lancent dans le terminal du service `vscode-pyspark` d'Onyxia.
Le quota du namespace est de 4 CPU : lancer le service avec `cpu 3000m` / `memory 3000Mi` pour laisser de la place au Job.
Tout enchainer d'un coup, depuis la racine du repo :

bash src/run_all.sh

```bash
# 0. Recuperer le projet
git clone https://github.com/maxwolfers/bigdata_project.git && cd bigdata_project
aws s3 mb "s3://$KUBERNETES_NAMESPACE" 2>/dev/null || true   # cree le bucket s'il n'existe pas

# 1. Bronze : Job Kubernetes qui telecharge le CSV et le depose sur S3
bash src/ingest/create_k8s_config.sh          # ConfigMap + Secret (relancable)
kubectl apply -f k8s/job-ingest-bronze.yaml
kubectl wait --for=condition=complete job/ingest-bronze --timeout=180s
kubectl logs job/ingest-bronze

# 2. Silver + gold : dbt + DuckDB, lecture et ecriture directes sur S3
pip install -r requirements.txt
cd src/dbt_sncf && dbt build --profiles-dir . && cd ../..
aws s3 ls "s3://$KUBERNETES_NAMESPACE/" --recursive --human-readable

# 3. Verification : PySpark relit le CSV brut et compare au gold
python src/verify/verify_spark.py
```

Relance : chaque etape est idempotente. Le script de l'etape 1 supprime l'ancien Job avant d'en creer un nouveau,
et dbt reecrit les fichiers Parquet. En cas d'erreur `ExpiredToken`, redemarrer le service Onyxia (identifiants S3 temporaires)
puis relancer `create_k8s_config.sh`.
