import configparser
import os
import socket
from datetime import datetime, timezone
from pathlib import Path

import duckdb

BUCKET = os.environ.get("BUCKET", "user-b-defelice-ece")
PREFIX = os.environ.get("PREFIX", "bigdata_project")
BASE = os.environ.get("BASE", f"s3://{BUCKET}/{PREFIX}")

RAW = f"{BASE}/raw/regularite-mensuelle-tgv-aqst.csv"
SILVER = f"{BASE}/processed/silver/tgv_liaisons_mensuel.parquet"
GOLD_LIAISONS = f"{BASE}/processed/gold/ponctualite_liaisons.parquet"
GOLD_ANNUEL = f"{BASE}/processed/gold/ponctualite_annuelle.parquet"
QUALITE = f"{BASE}/processed/qualite/controles_qualite.csv"

API_SNCF = "https://ressources.data.sncf.com/api/explore/v2.1/catalog/datasets/regularite-mensuelle-tgv-aqst/records"

COLONNES = [
    "date", "service", "gare_depart", "gare_arrivee", "duree_moyenne",
    "nb_train_prevu", "nb_annulation", "commentaire_annulation",
    "nb_train_depart_retard", "retard_moyen_depart", "retard_moyen_tous_trains_depart",
    "commentaire_retards_depart", "nb_train_retard_arrivee", "retard_moyen_arrivee",
    "retard_moyen_tous_trains_arrivee", "commentaires_retard_arrivee",
    "nb_train_retard_sup_15", "retard_moyen_trains_retard_sup15",
    "nb_train_retard_sup_30", "nb_train_retard_sup_60",
    "prct_cause_externe", "prct_cause_infra", "prct_cause_gestion_trafic",
    "prct_cause_materiel_roulant", "prct_cause_gestion_gare",
    "prct_cause_prise_en_charge_voyageurs",
]


def banner(etape):
    fichier_ns = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
    namespace = open(fichier_ns).read().strip() if os.path.exists(fichier_ns) else "inconnu"
    maintenant = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{maintenant} UTC] {etape} | namespace {namespace} | pod {socket.gethostname()} | duckdb {duckdb.__version__}", flush=True)


def identifiants():
    fichier = os.environ.get("AWS_SHARED_CREDENTIALS_FILE", os.path.expanduser("~/.aws/credentials"))
    profil = os.environ.get("AWS_PROFILE", "default")
    config = configparser.RawConfigParser()
    config.read(fichier)
    if config.has_section(profil):
        section = config[profil]
        return section["aws_access_key_id"], section["aws_secret_access_key"], section.get("aws_session_token", "")
    return os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"], os.environ.get("AWS_SESSION_TOKEN", "")


def connect():
    con = duckdb.connect()
    if BASE.startswith("s3://"):
        cle, secret, jeton = identifiants()
        endpoint = os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud")
        con.execute("INSTALL httpfs")
        con.execute("LOAD httpfs")
        con.execute(
            f"CREATE SECRET s3_onyxia (TYPE s3, KEY_ID '{cle}', SECRET '{secret}', SESSION_TOKEN '{jeton}', "
            f"ENDPOINT '{endpoint}', URL_STYLE 'path', REGION 'us-east-1')"
        )
    return con


def lire_sql(nom, **params):
    texte = (Path(__file__).parent / nom).read_text(encoding="utf-8")
    for cle, valeur in params.items():
        texte = texte.replace("{" + cle + "}", str(valeur))
    return texte


def afficher(con, titre, requete):
    resultat = con.execute(requete)
    colonnes = [c[0] for c in resultat.description]
    lignes = [["" if v is None else str(v) for v in ligne] for ligne in resultat.fetchall()]
    largeurs = [max(len(x) for x in [c] + [ligne[i] for ligne in lignes]) for i, c in enumerate(colonnes)]
    print(f"\n{titre}")
    print("  ".join(c.ljust(w) for c, w in zip(colonnes, largeurs)))
    for ligne in lignes:
        print("  ".join(v.ljust(w) for v, w in zip(ligne, largeurs)))
