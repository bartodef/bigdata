# Ponctualité des TGV par liaison

## Auteurs

DE FELICE Bartolomeo, EZZEMOURI Ilias (groupe 6)

## Prérequis

Service VSCode-pyspark Onyxia avec accès Kubernetes (namespace user-b-defelice-ece), Python 3.13, AWS CLI, kubectl, `pip install -r src/requirements.txt`, identifiants S3 Onyxia dans `~/.aws/` (valables 12 h) et accès internet.

## Jeu de données

- Nom : Régularité mensuelle TGV par liaisons (AQST), publié par SNCF Voyageurs
- URL : https://ressources.data.sncf.com/explore/dataset/regularite-mensuelle-tgv-aqst/
- Licence ODbL, téléchargé le 26/11/2026 (version du 02/10/2026, janvier 2018 à septembre 2026)
- Taille : 2 909 439 octets (2,9 Mo), 12 907 lignes, 26 colonnes, sha256 `f04ac89b158fa7ff998154e476319c23e94f95340e01a275955bee20a40fde26`

## Problématique

Quelles liaisons TGV ont le plus fort taux de trains en retard à l'arrivée entre 2018 et 2025, et quelle cause pèse le plus sur ces retards ? La ponctualité s'améliore-t-elle d'une année à l'autre ?

## Chemins S3

- Brut : `s3://user-b-defelice-ece/bigdata_project/raw/regularite-mensuelle-tgv-aqst.csv`
- Traité : `s3://user-b-defelice-ece/bigdata_project/processed/` (`silver/`, `gold/` pour le résultat final, `qualite/`)

## Reproduction (depuis la racine du dépôt, dans le terminal Onyxia)

```bash
bash src/01_ingestion.sh
kubectl create configmap tgv-pipeline-code --from-file=src/ --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic tgv-s3-credentials --from-file=credentials=$HOME/.aws/credentials --dry-run=client -o yaml | kubectl apply -f -
kubectl delete job tgv-transformation --ignore-not-found
kubectl apply -f k8s/job-transformation.yaml
kubectl wait --for=condition=complete job/tgv-transformation --timeout=300s
kubectl logs job/tgv-transformation
python3 src/03_verification.py
python3 src/04_benchmark.py
```

Le Job lance `02_transformation.py` (DuckDB) avec le code en ConfigMap et les identifiants S3 en Secret. Sans Kubernetes : `bash src/run_pipeline.sh`. Pour relancer, supprimer le Job avant, et recréer le Secret si S3 répond ExpiredToken.

Résultat attendu : ITALIE > PARIS LYON n°1 avec 32,63 % de retards, et 15,05 % en 2025.
