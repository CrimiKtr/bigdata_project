"""
src/05_spark.py : même nettoyage et même agrégation qu'en pandas, mais avec PySpark

But : utiliser Spark, vu en cours (modules Spark et Spark SQL), sur le même
service Onyxia vscode-pyspark, et vérifier qu'il donne les mêmes écarts
public / privé que le pipeline pandas (02_pipeline.py).

Entrée  : s3a://<S3_BUCKET>/bigdata_project/raw/fr-en-ips_colleges.csv
Sorties : s3a://<S3_BUCKET>/bigdata_project/processed/spark/ecart_public_prive/  (Parquet écrit par Spark)
          s3://<S3_BUCKET>/bigdata_project/processed/spark_resultats.json       (temps et comparaison)

Utilisation (terminal du service vscode-pyspark Onyxia) :
  export TZ=Europe/Paris S3_BUCKET=user-<identifiant>
  python src/02_pipeline.py        (le résultat pandas sert de référence)
  python src/05_spark.py

La session Spark tourne en mode local (2 cœurs) : le driver et les exécuteurs
partagent la JVM du service, comme dans les labs du cours. Le code des
transformations serait le même sur un cluster.
"""

import json
import os
import time
from datetime import datetime

import pandas as pd

from s3_utils import PROJET, _cles, afficher_contexte, ouvrir_stockage

IPS_MIN, IPS_MAX = 30, 200          # mêmes bornes que 02_pipeline.py
TOLERANCE = 0.02                    # arrondis : Spark arrondit « au plus proche », pandas « au pair »


def creer_session(bucket):
    """Session Spark avec accès S3A aux clés temporaires d'Onyxia (comme le lab PySpark du cours)."""
    from pyspark.sql import SparkSession

    key, secret, token, _ = _cles()   # ~/.aws/credentials rechargé en début de séance
    endpoint = os.environ["AWS_S3_ENDPOINT"].replace("https://", "").replace("http://", "")
    spark = (
        SparkSession.builder
        .appName("ips-colleges-spark")
        .master("local[2]")                 # 2 cœurs suffisent pour 4 Mo et limitent la mémoire
        # Le service est limité à 2 Go et VSCode en occupe déjà environ 1 : avec 1 Go
        # pour Spark, Kubernetes a tué le conteneur (essai du 28/11). On réduit donc la
        # mémoire du driver, on coupe l'interface web et on limite le nombre de partitions.
        .config("spark.driver.memory", "512m")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "Europe/Paris")
        # Accès S3 : le fournisseur « Temporary » est nécessaire à cause du jeton de session
        .config("spark.hadoop.fs.s3a.endpoint", f"https://{endpoint}")
        .config("spark.hadoop.fs.s3a.access.key", key)
        .config("spark.hadoop.fs.s3a.secret.key", secret)
        .config("spark.hadoop.fs.s3a.session.token", token or "")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def normaliser(nom):
    """'Rentrée scolaire' -> 'rentree_scolaire', même règle que 02_pipeline.py."""
    import re
    import unicodedata
    nom = unicodedata.normalize("NFKD", str(nom)).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "_", nom.lower()).strip("_")


def pipeline_spark(spark, chemin_csv, sep):
    """Lecture, nettoyage et agrégation en Spark. Renvoie (df_final, nb_brut, nb_propre)."""
    from pyspark.sql import functions as F

    # 1. Lecture : tout en texte (pas d'inferSchema, les types sont posés à la main ensuite)
    brut = spark.read.csv(chemin_csv, sep=sep, header=True, inferSchema=False, encoding="UTF-8")
    brut = brut.toDF(*[normaliser(c) for c in brut.columns])
    nb_brut = brut.count()

    # 2. Nettoyage, dans le même ordre que pandas
    df = brut.select([F.trim(F.col(c)).alias(c) for c in brut.columns])      # espaces parasites
    df = df.dropDuplicates()                                                 # doublons exacts
    df = df.dropDuplicates(["uai", "rentree_scolaire"])                      # un collège par rentrée
    df = (
        df.withColumn("ips", F.regexp_replace("ips", ",", ".").cast("double"))   # virgule décimale
          .withColumn("annee", F.regexp_extract("rentree_scolaire", r"(\d{4})", 1).cast("int"))
          .withColumn("secteur_min", F.lower(F.col("secteur")))
          .withColumn("secteur", F.when(F.col("secteur_min").startswith("pub"), "PUBLIC")
                                  .when(F.col("secteur_min").startswith("priv"), "PRIVE")
                                  .otherwise("AUTRE"))
          .withColumn("academie", F.upper("academie"))
          .filter(F.col("ips").isNotNull() & F.col("annee").isNotNull()
                  & (F.col("secteur") != "AUTRE")
                  & F.col("ips").between(IPS_MIN, IPS_MAX))
          .select("annee", "academie", "uai", "secteur", "ips")
    )
    nb_propre = df.count()

    # 3. Agrégation : IPS moyen par année, académie et secteur, puis pivot et écart
    par_secteur = (
        df.groupBy("annee", "academie", "secteur")
          .agg(F.count("uai").alias("nb"), F.round(F.avg("ips"), 2).alias("ips_moyen"))
    )
    final = (
        par_secteur.groupBy("annee", "academie")
        .pivot("secteur", ["PRIVE", "PUBLIC"])
        .agg(F.first("ips_moyen").alias("ips_moyen"), F.first("nb").alias("nb_colleges"))
    )
    final = (
        final.toDF(*[c.lower() for c in final.columns])   # prive_ips_moyen, public_ips_moyen, ...
        .withColumn("ecart_prive_moins_public",
                    F.round(F.col("prive_ips_moyen") - F.col("public_ips_moyen"), 2))
        .orderBy("annee", F.desc("ecart_prive_moins_public"))
    )
    return final, nb_brut, nb_propre


def main():
    bucket = os.environ.get("S3_BUCKET")
    if not bucket:
        raise SystemExit("Définissez votre bucket : export S3_BUCKET=user-<identifiant>")
    fs, base = ouvrir_stockage()
    afficher_contexte(base)

    # Séparateur du CSV : lu sur la première ligne du fichier brut
    with fs.open(f"{base}/raw/fr-en-ips_colleges.csv", "rb") as f:
        entete = f.readline().decode("utf-8-sig")
    sep = ";" if entete.count(";") > entete.count(",") else ","

    # Temps 1 : démarrage de la session Spark (JVM + configuration S3A)
    t0 = time.perf_counter()
    spark = creer_session(bucket)
    t_session = time.perf_counter() - t0
    print(f"Spark {spark.version} démarré en {t_session:.2f} s (mode {spark.sparkContext.master})")

    # Temps 2 : lecture S3 + nettoyage + agrégation + écriture Parquet
    t1 = time.perf_counter()
    final, nb_brut, nb_propre = pipeline_spark(
        spark, f"s3a://{bucket}/{PROJET}/raw/fr-en-ips_colleges.csv", sep)
    sortie = f"s3a://{bucket}/{PROJET}/processed/spark/ecart_public_prive"
    final.coalesce(1).write.mode("overwrite").parquet(sortie)
    t_traitement = time.perf_counter() - t1
    print(f"Lignes brutes : {nb_brut} | lignes conservées : {nb_propre}")
    print(f"Lecture + nettoyage + agrégation + écriture : {t_traitement:.2f} s")
    print("Écrit :", sortie)

    # Comparaison avec le résultat pandas (processed/ecart_public_prive.parquet)
    res_spark = final.toPandas()
    with fs.open(f"{base}/processed/ecart_public_prive.parquet", "rb") as f:
        res_pandas = pd.read_parquet(f)
    m = res_pandas.merge(res_spark, on=["annee", "academie"], how="outer",
                         suffixes=("_pandas", "_spark"), indicator=True)
    un_seul_cote = int((m["_merge"] != "both").sum())
    diff = (m["ecart_prive_moins_public_pandas"] - m["ecart_prive_moins_public_spark"]).abs()
    ecart_max = float(diff.max(skipna=True)) if diff.notna().any() else 0.0
    ok = un_seul_cote == 0 and ecart_max <= TOLERANCE

    print("\n=== Spark contre pandas : écart privé moins public par académie et par rentrée ===")
    print(f"Lignes comparées              : {len(m)}")
    print(f"Lignes présentes d'un seul côté : {un_seul_cote}")
    print(f"Écart maximal                 : {ecart_max:.4f} (tolérance {TOLERANCE})")
    print("RÉSULTAT                      :",
          "OK, Spark et pandas concordent" if ok else "DIFFÉRENCE, à examiner")

    print("\n=== Spark : 2021, écarts les plus forts ===")
    print(res_spark[res_spark["annee"] == res_spark["annee"].max()]
          .head(3)[["annee", "academie", "ecart_prive_moins_public"]].to_string(index=False))

    with fs.open(f"{base}/processed/spark_resultats.json", "w") as f:
        json.dump({
            "date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "version_spark": spark.version,
            "mode": spark.sparkContext.master,
            "demarrage_session_s": round(t_session, 2),
            "traitement_s": round(t_traitement, 2),
            "lignes_brutes": nb_brut,
            "lignes_conservees": nb_propre,
            "lignes_comparees": len(m),
            "lignes_un_seul_cote": un_seul_cote,
            "ecart_max_avec_pandas": round(ecart_max, 4),
            "concordance": ok,
        }, f, ensure_ascii=False, indent=2)
    print("\nRésultat enregistré dans processed/spark_resultats.json")
    spark.stop()


if __name__ == "__main__":
    main()
