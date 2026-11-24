import csv
import json
import os
import subprocess
import sys
import urllib.parse
import urllib.request

from common import API_SNCF, GOLD_ANNUEL, GOLD_LIAISONS, RAW, banner, connect

ANNEE_DEBUT = int(os.environ.get("ANNEE_DEBUT", "2018"))
ANNEE_FIN = int(os.environ.get("ANNEE_FIN", "2025"))
COPIE_LOCALE = "/tmp/verification_brut.csv"


def recuperer_brut():
    if not RAW.startswith("s3://"):
        return RAW
    profil = os.environ.get("AWS_PROFILE", "default")
    subprocess.run(["aws", "s3", "cp", RAW, COPIE_LOCALE, "--profile", profil, "--only-show-errors"], check=True)
    return COPIE_LOCALE


def sommes_csv(fichier, garder):
    total = {"prevus": 0, "annules": 0, "retards": 0}
    with open(fichier, encoding="utf-8-sig", newline="") as f:
        lecteur = csv.reader(f, delimiter=";")
        next(lecteur)
        for ligne in lecteur:
            if int(ligne[5]) > 0 and garder(ligne):
                total["prevus"] += int(ligne[5])
                total["annules"] += int(ligne[6])
                total["retards"] += int(ligne[12])
    return total


def sommes_api(filtre):
    parametres = {
        "select": "sum(nb_train_prevu) as prevus, sum(nb_annulation) as annules, sum(nb_train_retard_arrivee) as retards",
        "where": f"{filtre} and nb_train_prevu > 0",
    }
    with urllib.request.urlopen(API_SNCF + "?" + urllib.parse.urlencode(parametres), timeout=60) as reponse:
        resultat = json.load(reponse)["results"][0]
    return {cle: int(resultat[cle]) for cle in ("prevus", "annules", "retards")}


def comparer(titre, pipeline, autres):
    print(f"\n{titre}")
    identique = True
    for nom, valeurs in [("pipeline (gold S3)", pipeline)] + autres:
        taux = 100 * valeurs["retards"] / (valeurs["prevus"] - valeurs["annules"])
        print(f"  {nom:<20} prévus {valeurs['prevus']:>7}   annulés {valeurs['annules']:>6}   "
              f"en retard {valeurs['retards']:>6}   taux {taux:.2f} %")
        identique = identique and valeurs == pipeline
    print("  résultat :", "OK, les 3 calculs donnent exactement les mêmes chiffres" if identique else "ÉCART")
    return identique


banner("vérification")
con = connect()
fichier = recuperer_brut()
periode = f"date >= date'{ANNEE_DEBUT}-01-01' and date <= date'{ANNEE_FIN}-12-31'"

depart, arrivee, prevus, annules, retards = con.execute(
    f"SELECT gare_depart, gare_arrivee, trains_prevus, trains_annules, trains_retard_arrivee "
    f"FROM read_parquet('{GOLD_LIAISONS}') WHERE rang = 1"
).fetchone()
ok_liaison = comparer(
    f"Liaison classée n°1 : {depart} > {arrivee} ({ANNEE_DEBUT}-{ANNEE_FIN})",
    {"prevus": int(prevus), "annules": int(annules), "retards": int(retards)},
    [
        ("python csv (brut)", sommes_csv(fichier, lambda l: l[2].strip().upper() == depart
                                         and l[3].strip().upper() == arrivee
                                         and ANNEE_DEBUT <= int(l[0][:4]) <= ANNEE_FIN)),
        ("API SNCF", sommes_api(f'gare_depart = "{depart}" and gare_arrivee = "{arrivee}" and {periode}')),
    ],
)

prevus, annules, retards = con.execute(
    f"SELECT trains_prevus, trains_annules, trains_retard_arrivee FROM read_parquet('{GOLD_ANNUEL}') WHERE annee = {ANNEE_FIN}"
).fetchone()
ok_annee = comparer(
    f"Total de l'année {ANNEE_FIN} (toutes liaisons)",
    {"prevus": int(prevus), "annules": int(annules), "retards": int(retards)},
    [
        ("python csv (brut)", sommes_csv(fichier, lambda l: int(l[0][:4]) == ANNEE_FIN)),
        ("API SNCF", sommes_api(f"date >= date'{ANNEE_FIN}-01-01' and date <= date'{ANNEE_FIN}-12-31'")),
    ],
)

sys.exit(0 if ok_liaison and ok_annee else 1)
