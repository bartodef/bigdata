#!/usr/bin/env bash
# Lab 11 Hop, partie 2 : verification des sorties silver (a lancer apres silver-users puis silver-orders dans Hop Web)
# Lancement depuis ~/work/bigdata : bash lab-11/lab-hop-verif.sh 2>&1 | tee lab-11/sortie-hop-verif.txt
cd "$(dirname "$0")/.."
export AWS_PAGER=""
export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
S3_ENDPOINT_URL=$(aws configure get endpoint_url --profile 'default' || echo "https://$AWS_S3_ENDPOINT")

echo "=== Fichiers ecrits par Hop"
aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/silver/hop/"
aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/quarantine/" --recursive || echo "pas de quarantaine (aucune ligne rejetee)"

echo "=== Secret S3 de DuckDB"
# comme au lab 4 : le secret persistant garde les anciennes cles, on le refait avec le profil default
if ! duckdb -init init.sql -c "SELECT count(*) AS users FROM read_csv(getvariable('bucket') || '/bronze/users.csv')" 2>/dev/null; then
  echo "secret expire, recreation depuis le profil default"
  duckdb -c "
    DROP PERSISTENT SECRET IF EXISTS s3_onyxia_connection;
    CREATE PERSISTENT SECRET s3_onyxia_connection (
      TYPE s3,
      KEY_ID '$(aws configure get aws_access_key_id --profile 'default')',
      SECRET '$(aws configure get aws_secret_access_key --profile 'default')',
      SESSION_TOKEN '$(aws configure get aws_session_token --profile 'default')',
      ENDPOINT '${S3_ENDPOINT_URL#https://}',
      REGION '$(aws configure get region --profile 'default' || echo us-east-1)',
      URL_STYLE 'path');" > /dev/null
  duckdb -init init.sql -c "SELECT count(*) AS users FROM read_csv(getvariable('bucket') || '/bronze/users.csv')"
fi

echo "=== Users (requete de l'enonce)"
duckdb -init init.sql -c "
  SELECT count(*) AS users,
         count(city) AS with_city
  FROM read_parquet(getvariable('bucket') || '/silver/hop/users*.parquet')
"
duckdb -init init.sql -c "DESCRIBE SELECT * FROM read_parquet(getvariable('bucket') || '/silver/hop/users*.parquet')"
echo "users sans ville"
duckdb -init init.sql -c "
  SELECT replace(street, chr(10), ' ') AS street, city, state, zip_code
  FROM read_parquet(getvariable('bucket') || '/silver/hop/users*.parquet')
  WHERE city IS NULL
"

echo "=== Orders (requete de l'enonce)"
duckdb -init init.sql -c "
  SELECT count(*) AS orders, sum(quantity) AS units,
         min(ordered_at) AS first_order, max(ordered_at) AS last_order
  FROM read_parquet(getvariable('bucket') || '/silver/hop/orders*.parquet')
"
duckdb -init init.sql -c "DESCRIBE SELECT * FROM read_parquet(getvariable('bucket') || '/silver/hop/orders*.parquet')"

echo "=== Comparaison avec le silver Spark du lab 7"
duckdb -init init.sql -c "
  WITH h AS (FROM read_parquet(getvariable('bucket') || '/silver/hop/users*.parquet')),
       s AS (FROM read_parquet(getvariable('bucket') || '/silver/spark/users.parquet/part-*'))
  SELECT count(*) AS users,
         count(*) FILTER (WHERE h.user_id IS NULL OR s.user_id IS NULL) AS manquants,
         count(*) FILTER (WHERE h.username IS DISTINCT FROM s.username OR h.name IS DISTINCT FROM s.name
                             OR h.sex IS DISTINCT FROM s.sex OR h.email IS DISTINCT FROM s.email) AS diff_texte,
         count(*) FILTER (WHERE h.street IS DISTINCT FROM s.street OR h.city IS DISTINCT FROM s.city
                             OR h.state IS DISTINCT FROM s.state OR h.zip_code IS DISTINCT FROM s.zip_code) AS diff_adresse,
         count(*) FILTER (WHERE CAST(h.birthdate AS DATE) IS DISTINCT FROM s.birthdate) AS diff_birthdate
  FROM h FULL JOIN s ON h.user_id = s.user_id
"
duckdb -init init.sql -c "
  WITH h AS (FROM read_parquet(getvariable('bucket') || '/silver/hop/orders*.parquet')),
       s AS (FROM read_parquet(getvariable('bucket') || '/silver/spark/orders.parquet/part-*'))
  SELECT (SELECT count(*) FROM h) AS orders_hop, (SELECT count(*) FROM s) AS orders_spark,
         (SELECT sum(quantity) FROM h) AS units_hop, (SELECT sum(quantity) FROM s) AS units_spark,
         (SELECT count(*) FROM h ANTI JOIN s USING (order_id)) AS seulement_hop,
         (SELECT count(*) FROM s ANTI JOIN h USING (order_id)) AS seulement_spark
"
duckdb -init init.sql -c "
  WITH h AS (FROM read_parquet(getvariable('bucket') || '/silver/hop/orders*.parquet')),
       s AS (FROM read_parquet(getvariable('bucket') || '/silver/spark/orders.parquet/part-*'))
  SELECT count(*) AS orders,
         count(*) FILTER (WHERE h.ordered_at = date_trunc('millisecond', s.ordered_at)) AS meme_ms,
         max(epoch_us(s.ordered_at) - epoch_us(h.ordered_at)) AS ecart_max_us,
         count(*) FILTER (WHERE h.user_id <> s.user_id OR h.quantity <> s.quantity OR h.product <> s.product) AS diff_autres
  FROM h JOIN s USING (order_id)
"

echo "=== Copie du projet Hop dans le repo"
POD=$(kubectl get pod -l app.kubernetes.io/name=hop-web -o jsonpath='{.items[0].metadata.name}')
rm -rf ./lab_hop/hop-project
kubectl cp "$POD":/home/hop/hop-project ./lab_hop/hop-project
rm -rf ./lab_hop/hop-project/lost+found
find ./lab_hop/hop-project -type f | sort
echo "=== Fin"
