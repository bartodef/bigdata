#!/usr/bin/env bash
set -euo pipefail

BUCKET="${BUCKET:-user-b-defelice-ece}"
PREFIX="${PREFIX:-bigdata_project}"
PROFIL="${AWS_PROFILE:-default}"
URL="https://ressources.data.sncf.com/api/explore/v2.1/catalog/datasets/regularite-mensuelle-tgv-aqst/exports/csv?use_labels=true"
DOSSIER="${DOSSIER:-data/raw}"
FICHIER="regularite-mensuelle-tgv-aqst.csv"
CIBLE="s3://${BUCKET}/${PREFIX}/raw/${FICHIER}"
NAMESPACE="$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace 2>/dev/null || echo inconnu)"

echo "[$(date -u '+%Y-%m-%d %H:%M:%S') UTC] ingestion | namespace ${NAMESPACE} | pod $(hostname)"
mkdir -p "${DOSSIER}"
curl -sSL --fail -o "${DOSSIER}/${FICHIER}" "${URL}"

TAILLE=$(stat -c %s "${DOSSIER}/${FICHIER}")
SHA=$(sha256sum "${DOSSIER}/${FICHIER}" | cut -d' ' -f1)
echo "source   : ${URL}"
echo "fichier  : ${DOSSIER}/${FICHIER}"
echo "taille   : ${TAILLE} octets"
echo "lignes   : $(wc -l < "${DOSSIER}/${FICHIER}") lignes de texte"
echo "sha256   : ${SHA}"

if [ "${TAILLE}" -lt 1000000 ] || [ "${TAILLE}" -gt 5000000 ]; then
    echo "erreur : le fichier doit faire entre 1 Mo et 5 Mo" >&2
    exit 1
fi

aws s3 cp "${DOSSIER}/${FICHIER}" "${CIBLE}" --profile "${PROFIL}" \
    --metadata "source=ressources.data.sncf.com,telechargement=$(date -u +%Y-%m-%d),sha256=${SHA}"
aws s3 ls "s3://${BUCKET}/${PREFIX}/raw/" --profile "${PROFIL}"
