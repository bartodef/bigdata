# Ponctualité des TGV par liaison

## Auteurs

DE FELICE Bartolomeo, EZZEMOURI Ilias (groupe 6)

## Prérequis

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
