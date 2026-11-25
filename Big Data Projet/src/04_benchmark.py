import os
import statistics
import subprocess
import time

import duckdb
import pandas as pd

from common import BASE, COLONNES, RAW, SILVER, banner, connect

REPETITIONS = int(os.environ.get("REPETITIONS", "5"))
COPIE_LOCALE = "/tmp/benchmark_brut.csv"


def mesurer(fonction):
    temps = []
    resultat = None
    for _ in range(REPETITIONS):
        t = time.perf_counter()
        resultat = fonction()
        temps.append(time.perf_counter() - t)
    return statistics.median(temps), resultat


def taille(chemin):
    if not chemin.startswith("s3://"):
        return os.path.getsize(chemin)
    profil = os.environ.get("AWS_PROFILE", "default")
    sortie = subprocess.run(["aws", "s3", "ls", chemin, "--profile", profil], capture_output=True, text=True, check=True)
    return int(sortie.stdout.split()[2])


def requete_csv(fichier):
    return f"""
        SELECT count(*), sum(retards) FROM (
            SELECT gare_depart, gare_arrivee, sum(TRY_CAST(nb_train_retard_arrivee AS INTEGER)) AS retards
            FROM read_csv('{fichier}', delim = ';', header = true, all_varchar = true, names = {COLONNES})
            WHERE TRY_CAST(nb_train_prevu AS INTEGER) > 0 AND left(date, 4) BETWEEN '2018' AND '2025'
            GROUP BY gare_depart, gare_arrivee)
    """


REQUETE_PARQUET = f"""
    SELECT count(*), sum(retards) FROM (
        SELECT gare_depart, gare_arrivee, sum(nb_train_retard_arrivee) AS retards
        FROM read_parquet('{SILVER}')
        WHERE annee BETWEEN 2018 AND 2025
        GROUP BY gare_depart, gare_arrivee)
"""


def duckdb_local():
    return duckdb.connect().execute(requete_csv(fichier)).fetchone()


def pandas_local():
    df = pd.read_csv(fichier, sep=";", header=0, names=COLONNES, encoding="utf-8-sig", dtype={"date": str})
    df = df[(df["nb_train_prevu"] > 0) & df["date"].str[:4].between("2018", "2025")]
    groupes = df.groupby(["gare_depart", "gare_arrivee"])["nb_train_retard_arrivee"].sum()
    return len(groupes), int(groupes.sum())


def spark_local():
    from pyspark.sql import functions as F
    df = spark.read.csv(fichier, sep=";", header=True, multiLine=True, quote='"', escape='"').toDF(*COLONNES)
    df = df.where((F.col("nb_train_prevu").cast("int") > 0) & F.substring("date", 1, 4).between("2018", "2025"))
    groupes = df.groupBy("gare_depart", "gare_arrivee").agg(F.sum(F.col("nb_train_retard_arrivee").cast("int")).alias("r"))
    ligne = groupes.agg(F.count("*"), F.sum("r")).collect()[0]
    return ligne[0], int(ligne[1])


banner("benchmark")
print(f"{os.cpu_count()} coeurs visibles, médiane de {REPETITIONS} exécutions, même calcul partout (retards par liaison 2018-2025)")

if RAW.startswith("s3://"):
    profil = os.environ.get("AWS_PROFILE", "default")
    subprocess.run(["aws", "s3", "cp", RAW, COPIE_LOCALE, "--profile", profil, "--only-show-errors"], check=True)
    fichier = COPIE_LOCALE
else:
    fichier = RAW

resultats = []
resultats.append(("DuckDB, CSV local", *mesurer(duckdb_local), ""))
resultats.append(("pandas, CSV local", *mesurer(pandas_local), ""))

t = time.perf_counter()
from pyspark.sql import SparkSession
spark = SparkSession.builder.master("local[*]").appName("benchmark_tgv").config("spark.ui.enabled", "false").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
demarrage_spark = time.perf_counter() - t
resultats.append(("Spark local[*], CSV local", *mesurer(spark_local), f"+ {demarrage_spark:.1f} s de démarrage"))
spark.stop()

con = connect()
resultats.append(("DuckDB, CSV brut sur S3", *mesurer(lambda: con.execute(requete_csv(RAW)).fetchone()), ""))
resultats.append(("DuckDB, Parquet silver sur S3", *mesurer(lambda: con.execute(REQUETE_PARQUET).fetchone()), ""))

print()
for nom, duree, (liaisons, retards), note in resultats:
    print(f"{nom:<32} {duree:>7.3f} s  {note:<24} -> {liaisons} liaisons, {retards} trains en retard")

taille_csv = taille(RAW)
taille_parquet = taille(SILVER)
print(f"\ntaille CSV brut : {taille_csv / 1e6:.2f} Mo")
print(f"taille Parquet silver (zstd) : {taille_parquet / 1e6:.2f} Mo, soit {100 * taille_parquet / taille_csv:.0f} % du CSV")
