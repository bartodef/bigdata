import os
import time

from common import (BASE, GOLD_ANNUEL, GOLD_LIAISONS, QUALITE, RAW, SILVER,
                    afficher, banner, connect, lire_sql)

ANNEE_DEBUT = int(os.environ.get("ANNEE_DEBUT", "2018"))
ANNEE_FIN = int(os.environ.get("ANNEE_FIN", "2025"))
MIN_TRAINS = int(os.environ.get("MIN_TRAINS", "1000"))

banner("transformation")
debut = time.perf_counter()
con = connect()
print(f"lecture de {RAW}")

etapes = [
    ("silver", lire_sql("silver.sql", raw=RAW)),
    ("contrôles qualité", lire_sql("controles_qualite.sql", raw=RAW)),
    ("gold liaisons", lire_sql("gold_liaisons.sql", annee_debut=ANNEE_DEBUT, annee_fin=ANNEE_FIN, min_trains=MIN_TRAINS)),
    ("gold annuel", lire_sql("gold_annuel.sql")),
]
for nom, requete in etapes:
    t = time.perf_counter()
    con.execute(requete)
    print(f"étape {nom} : {time.perf_counter() - t:.2f} s")

afficher(con, "Contrôles qualité", "SELECT id, controle, lignes, traitement FROM controles ORDER BY id")
afficher(
    con,
    f"Top 10 des liaisons les moins ponctuelles ({ANNEE_DEBUT}-{ANNEE_FIN}, au moins {MIN_TRAINS} trains circulés)",
    "SELECT rang, liaison, trains_circules AS circules, trains_retard_arrivee AS retards, "
    "taux_retard_pct AS taux_pct, cause_principale AS cause, part_cause_principale_pct AS part_pct "
    "FROM gold_liaisons ORDER BY rang LIMIT 10",
)
afficher(
    con,
    "Évolution par année (toutes liaisons)",
    "SELECT annee, nb_mois, nb_liaisons AS liaisons, trains_circules AS circules, "
    "trains_retard_arrivee AS retards, taux_retard_pct AS taux_pct, taux_annulation_pct AS annul_pct "
    "FROM gold_annuel ORDER BY annee",
)
afficher(
    con,
    "Part des causes de retard par année (%)",
    "SELECT annee, part_externe_pct AS externes, part_infra_pct AS infra, part_trafic_pct AS trafic, "
    "part_materiel_pct AS materiel, part_gare_pct AS gare, part_voyageurs_pct AS voyageurs "
    "FROM gold_annuel ORDER BY annee",
)

sorties = [
    ("silver", SILVER, "FORMAT parquet, COMPRESSION zstd"),
    ("gold_liaisons", GOLD_LIAISONS, "FORMAT parquet"),
    ("gold_liaisons", GOLD_LIAISONS.replace(".parquet", ".csv"), "HEADER, DELIMITER ';'"),
    ("gold_annuel", GOLD_ANNUEL, "FORMAT parquet"),
    ("gold_annuel", GOLD_ANNUEL.replace(".parquet", ".csv"), "HEADER, DELIMITER ';'"),
    ("controles", QUALITE, "HEADER, DELIMITER ';'"),
]
print()
for table, chemin, options in sorties:
    if not BASE.startswith("s3://"):
        os.makedirs(os.path.dirname(chemin), exist_ok=True)
    con.execute(f"COPY {table} TO '{chemin}' ({options})")
    lignes = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    print(f"écrit {chemin} ({lignes} lignes)")

print(f"\ndurée totale : {time.perf_counter() - debut:.2f} s")
