"""Verification independante du resultat gold avec PySpark.

Spark relit le CSV BRUT de la couche bronze (pas les sorties dbt), recalcule le classement
des liaisons avec sa propre logique, puis le compare a gold_classement_liaisons.parquet
produit par dbt + DuckDB. Le script mesure aussi le temps de chaque moteur.

Lancement (terminal du service vscode-pyspark) :
    python src/verify/verify_spark.py
"""
import csv
import io
import os
import time

import boto3
import duckdb
from pyspark.sql import SparkSession, functions as F

BUCKET = os.environ["KUBERNETES_NAMESPACE"]
ENDPOINT = os.environ.get("AWS_ENDPOINT_URL") or f"https://{os.environ['AWS_S3_ENDPOINT']}"
BRONZE_KEY = "bronze/sncf/regularite-mensuelle-tgv-aqst.csv"
GOLD_KEY = "gold/sncf/gold_classement_liaisons.parquet"
SEUIL_TRAINS = 2000

COLS = ["mois", "service", "gare_depart", "gare_arrivee", "duree", "nb_prevus", "nb_annules", "c1",
        "nb_retard_depart", "r1", "r2", "c2", "nb_retard_arrivee", "r3", "r4", "c3",
        "nb_retard_15", "r5", "nb_retard_30", "nb_retard_60",
        "externe", "infrastructure", "gestion_trafic", "materiel_roulant", "gestion_gare", "voyageurs"]
CAUSES = ["externe", "infrastructure", "gestion_trafic", "materiel_roulant", "gestion_gare", "voyageurs"]

print(f"Namespace : {BUCKET}  |  {time.strftime('%Y-%m-%d %H:%M:%S %Z')}")

# ---------------------------------------------------------------- 1. Spark
t0 = time.time()
spark = (
    SparkSession.builder.appName("verify-sncf").master("local[2]")
    .config("spark.hadoop.fs.s3a.endpoint", ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
t_session = time.time() - t0

t1 = time.time()
raw = (spark.read.option("header", True).option("sep", ";").option("multiLine", True)
       .option("quote", '"').option("escape", '"').csv(f"s3a://{BUCKET}/{BRONZE_KEY}")
       .toDF(*COLS))
n_raw = raw.count()

df = (raw
      .withColumn("service", F.upper(F.trim("service")))
      .withColumn("liaison", F.concat_ws(" -> ",
                  F.upper(F.regexp_replace(F.trim("gare_depart"), r"\s+", " ")),
                  F.upper(F.regexp_replace(F.trim("gare_arrivee"), r"\s+", " "))))
      .withColumn("nb_prevus", F.col("nb_prevus").cast("int"))
      .withColumn("nb_annules", F.col("nb_annules").cast("int"))
      .withColumn("nb_retard_arrivee", F.col("nb_retard_arrivee").cast("int")))
for c in CAUSES:
    df = df.withColumn(c, F.col(c).cast("double"))

# memes regles metier que dbt : on ecarte les lignes incoherentes
ok = df.filter((F.col("nb_prevus") > 0) & (F.col("nb_annules") <= F.col("nb_prevus")))
agg = (ok.groupBy("service", "liaison").agg(
           F.sum(F.col("nb_prevus") - F.col("nb_annules")).alias("nb_circules"),
           F.sum("nb_retard_arrivee").alias("nb_retard_arrivee"),
           *[F.sum(F.col(c) * F.col("nb_retard_arrivee")).alias("w_" + c) for c in CAUSES])
       .filter(F.col("nb_circules") >= SEUIL_TRAINS)
       .withColumn("taux_spark", F.round(F.col("nb_retard_arrivee") / F.col("nb_circules"), 4)))
w = F.greatest(*[F.col("w_" + c) for c in CAUSES])
cause = F.when(w == F.col("w_" + CAUSES[0]), CAUSES[0])
for c in CAUSES[1:]:
    cause = cause.when(w == F.col("w_" + c), c)
spark_res = agg.withColumn("cause_spark", cause).select("service", "liaison", "nb_circules",
                                                          "taux_spark", "cause_spark").toPandas()
t_spark = time.time() - t1

# ---------------------------------------------------------------- 2. Resultat dbt (gold)
s3 = boto3.client("s3", endpoint_url=ENDPOINT)
gold_bytes = s3.get_object(Bucket=BUCKET, Key=GOLD_KEY)["Body"].read()
open("/tmp/gold.parquet", "wb").write(gold_bytes)
gold = duckdb.sql("select rang, service, liaison, taux_retard_arrivee, cause_dominante "
                  "from '/tmp/gold.parquet'").df()

# ---------------------------------------------------------------- 3. Comparaison
m = gold.merge(spark_res, on=["service", "liaison"], how="outer", indicator=True)
manquantes = (m["_merge"] != "both").sum()
both = m[m["_merge"] == "both"]
ecart_max = (both["taux_retard_arrivee"] - both["taux_spark"]).abs().max()
causes_diff = (both["cause_dominante"] != both["cause_spark"]).sum()

print(f"\nLignes bronze lues par Spark : {n_raw}")
print(f"Liaisons classees : dbt={len(gold)}  spark={len(spark_res)}  presentes d'un seul cote={manquantes}")
print(f"Ecart max de taux de retard : {ecart_max:.6f}  |  causes dominantes differentes : {causes_diff}")
print("\nTop 5 (dbt vs Spark) :")
print(both.sort_values("rang")[["rang", "liaison", "taux_retard_arrivee", "taux_spark",
                                "cause_dominante", "cause_spark"]].head(5).to_string(index=False))

# ---------------------------------------------------------------- 4. Controle manuel (Python pur)
top = both.sort_values("rang").iloc[0]
txt = s3.get_object(Bucket=BUCKET, Key=BRONZE_KEY)["Body"].read().decode("utf-8-sig")
circ = ret = 0
for r in list(csv.reader(io.StringIO(txt), delimiter=";"))[1:]:
    lia = " -> ".join(" ".join(x.split()).upper() for x in (r[2], r[3]))
    if r[1].strip().upper() == top["service"] and lia == top["liaison"]:
        p, a = int(r[5]), int(r[6])
        if p > 0 and a <= p:
            circ += p - a
            ret += int(r[12])
print(f"\nControle Python pur pour {top['liaison']} : {ret}/{circ} = {ret / circ:.4f} "
      f"(dbt {top['taux_retard_arrivee']:.4f})")

# ---------------------------------------------------------------- 5. Temps
t2 = time.time()
duckdb.sql(f"""
    create or replace secret s (type s3, key_id '{os.environ["AWS_ACCESS_KEY_ID"]}',
      secret '{os.environ["AWS_SECRET_ACCESS_KEY"]}', session_token '{os.environ.get("AWS_SESSION_TOKEN", "")}',
      endpoint '{ENDPOINT.replace("https://", "").rstrip("/")}', url_style 'path', region 'us-east-1')""")
duckdb.sql(f"""select gare_depart, gare_arrivee, sum(try_cast(nb_prevus as int)) from read_csv(
      's3://{BUCKET}/{BRONZE_KEY}', delim=';', header=true, all_varchar=true,
      names={COLS}) group by all""").fetchall()
t_duck = time.time() - t2
print(f"\nTemps : demarrage session Spark {t_session:.1f} s | calcul Spark {t_spark:.1f} s | "
      f"meme lecture + agregation DuckDB {t_duck:.1f} s")
verdict = manquantes == 0 and ecart_max < 1e-4 and causes_diff == 0 and abs(ret / circ - top["taux_retard_arrivee"]) < 1e-4
print("VERIFICATION :", "OK" if verdict else "ECARTS A ANALYSER")
spark.stop()
