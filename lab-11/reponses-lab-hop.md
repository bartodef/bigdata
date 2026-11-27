# Lab 11 Apache Hop

J'ai fait la version Kubernetes du lab (`lab-2-1-deployment.md` puis `lab-2-2.md`) : Hop Web 2.19.0 tourne dans mon namespace et les pipelines lisent et écrivent directement dans mon bucket. Tout se lance depuis la racine du projet (`~/work/bigdata`) :

- `lab-11/lab-hop-deploy.sh` : déploiement de Hop Web (ConfigMap avec le `server.xml`, Secret `hop-s3`, PVC, Deployment, Service, Ingress), sortie dans `lab-11/sortie-hop-deploy.txt`.
- les pipelines sont faits dans l'interface de Hop Web : `lab_hop/hop-project/pipelines/silver-users.hpl` (le mien) et `silver-orders.hpl` (celui fourni).
- `lab-11/lab-hop-verif.sh` : vérification avec DuckDB, comparaison avec le silver Spark du lab 7 et copie du projet Hop dans le repo, sortie dans `lab-11/sortie-hop-verif.txt`.

## Déploiement

Le namespace a un quota de 4 CPU / 4Gi en limites et 1 CPU / 1Gi en requests. Le pod Hop demande 2 CPU / 2000Mi et vscode a déjà 2 CPU / 2000Mi depuis le lab 10. Avec Trino et Polaris encore lancés il restait seulement 250m de CPU, donc je les ai mis à 0 replica pendant le lab (`kubectl scale`, le PVC de PostgreSQL est gardé). Je n'ai pas refait le patch du statefulset vscode : les limites étaient déjà bonnes et le patch redémarre le pod, ce qui efface `~/.aws`.

Avant de lancer le script j'ai dû remettre mes identifiants S3 dans le profil `default`, ils avaient expiré (`InvalidAccessKeyId`).

Le pod est Running en 10 s et `curl http://hop-web:8080/ui` répond 200. Le `server.xml` avec le `RemoteIpValve` est monté depuis la ConfigMap, sinon Tomcat ne sait pas que la page est en https (c'est l'Ingress qui fait le TLS) et Hop Web génère des liens en http que le navigateur bloque.

## Projet, environnement et connexion S3

- projet `hop-project` dans `/home/hop/hop-project` (c'est le PVC du pod)
- environnement `hop-project-development` (Development) avec le fichier `${PROJECT_HOME}/hop-project-env.json` qui contient `LAB_BUCKET_NAME` et `AWS_S3_ENDPOINT`
- connexion S3 en authentification Default : les clés viennent des variables d'environnement du pod (Secret `hop-s3`), il n'y a aucune clé dans le projet

J'ai eu un problème avec la connexion S3. Je l'avais appelée `Onyxia` comme dans l'énoncé et le premier lancement de silver-users a planté avec `No file(s) specified`. En ouvrant `onyxia://user-b-defelice-ece/bronze` dans l'explorateur de fichiers de Hop, l'erreur montrait qu'il cherchait `file:///usr/local/tomcat/onyxia:/user-b-defelice-ece`, donc un fichier local. Hop utilise le nom de la connexion comme schéma d'URL et il tient compte des majuscules. J'ai renommé la connexion en `onyxia` et ça a marché.

## Pipeline silver-users

Le pipeline suit l'énoncé : Text file input (avec "Allow breaks in enclosed fields" pour l'adresse sur 2 lignes), String operations (trim, sex en majuscules, mail en minuscules), Select values (uuid devient user_id et mail devient email), Regex evaluation (une seule regex avec 4 groupes pour street, city, state et zip_code), Filter rows (user_id pas nul et email qui contient @), puis Parquet file output pour les lignes valides et Text file output pour la quarantaine. Le paramètre `DATA_ROOT` vaut `onyxia://${LAB_BUCKET_NAME}`.

Résultat : 51 lignes lues (l'en-tête et 50 users), 50 lignes écrites dans `silver/hop/users-00-0001.parquet` et 0 en quarantaine, donc le fichier de quarantaine n'a pas été créé (option "Do not create file at start"). Le pipeline a pris 25.8 s mais c'est surtout le démarrage : il a mis 22 s avant d'ouvrir le fichier sur S3 (première utilisation de la connexion), ensuite le Parquet file output prend 2.8 s et les autres transforms moins de 0.1 s.

DuckDB donne 50 users dont 44 avec une ville, comme dans l'énoncé. Les 6 sans ville sont les adresses militaires (Unit ... Box ..., PSC ..., états AE, AP et AA).

## Pipeline silver-orders

Copié dans le pod avec `kubectl exec ... curl`, puis lancé avec le `DATA_ROOT` par défaut (le bucket). Il a pris 3 s.

- Text file input : 2830 lignes lues (l'en-tête et 2829 commandes)
- Stream lookup : 2879 lignes lues, les 2829 commandes plus les 50 users de la deuxième branche
- Filter rows : aucune commande d'un user inconnu, donc pas de quarantaine
- Unique rows : 2829 lignes en entrée et en sortie, il n'y a pas de doublon dans mon bronze
- Parquet file output : 2829 lignes dans `silver/hop/orders-00-0001.parquet`

DuckDB donne 2829 commandes, 8615 unités, première commande le 2020-01-01 à 00:02:17.891 et dernière le 2020-04-27 à 20:12:06.167. Ce ne sont pas les chiffres de l'énoncé (5000 commandes et 14976 unités) parce que mon bronze a été généré avec les options par défaut du générateur, comme pour les labs 7 et 8. Par contre c'est exactement mon silver Spark du lab 7 :

- users : 50 des deux côtés, aucun manquant et aucune différence sur username, name, sex, email, l'adresse et la date de naissance
- orders : 2829 commandes et 8615 unités des deux côtés, aucun order_id qui existe d'un seul côté
- ordered_at : pour les 2829 commandes la date Hop est égale à la date Spark tronquée à la milliseconde. L'écart max est 999 µs donc c'est bien tronqué et pas arrondi.

Les types changent un peu par rapport à Spark. birthdate sort en `timestamp with time zone` car le type Date de Hop est un timestamp en millisecondes (Spark avait un vrai DATE). ordered_at est à la milliseconde au lieu de la microseconde. quantity est en bigint parce qu'un Integer dans Hop est un entier sur 64 bits.

## Questions

### Pourquoi Unique rows a besoin d'un Sort rows avant ? Que fait Spark à la place ?

Unique rows compare chaque ligne seulement avec la précédente, il enlève les doublons uniquement s'ils se suivent. Sans le tri, deux lignes du même order_id séparées par d'autres lignes passeraient toutes les deux. Le Sort rows trie par order_id puis par ordered_at décroissant, donc les doublons sont collés avec le plus récent en premier, et Unique rows garde la première ligne de chaque order_id. Unique rows n'a presque rien en mémoire, mais Sort rows doit lire toutes les lignes avant d'en sortir une (au delà d'un million de lignes il écrit des fichiers temporaires sur le disque).

Dans Spark (lab 7) j'avais une fenêtre `partitionBy("order_id").orderBy(desc("ordered_at"))` avec `row_number() == 1`. Spark fait un shuffle : toutes les lignes d'un même order_id vont dans la même partition, puis il trie seulement à l'intérieur de chaque partition, en parallèle. Il n'y a pas de tri global de toutes les données. Hop a aussi un "Unique rows (HashSet)" qui n'a pas besoin de tri, mais il garde toutes les clés en mémoire et on ne choisit pas quelle ligne est gardée.

### Comparer le pipeline users avec le DataFrame stg_users du lab Spark

Ce sont les mêmes étapes et le résultat est identique (aucune différence sur les 50 users) :

- lecture : `multiLine=True` dans Spark, "Allow breaks in enclosed fields" dans Hop
- nettoyage : `F.trim`, `F.upper` et `F.lower` dans Spark, String operations dans Hop
- renommage : `alias` dans Spark, Select values dans Hop
- adresse : dans Spark je coupais sur `\n` puis je faisais 3 `regexp_extract` sur la deuxième ligne, et il fallait transformer la ville vide `''` en NULL avec `when`. Dans Hop une seule regex suffit et le groupe de la ville est optionnel, donc il donne directement NULL pour les adresses militaires.
- contrôle : Hop a en plus le Filter rows et la quarantaine, stg_users ne filtrait rien
- sortie : Spark écrit un dossier `users.parquet/` avec un part-file et un `_SUCCESS`, Hop écrit un seul fichier `users-00-0001.parquet`

La vraie différence est la façon de travailler. Dans Spark c'est du code Python, le plan est optimisé au moment de l'action et ça peut tourner sur un cluster. Dans Hop on dessine le pipeline, toutes les transforms démarrent en même temps dans la même JVM et les lignes passent de l'une à l'autre par les hops, sans optimiseur. Le pipeline est un fichier XML (.hpl) qu'on met dans git, c'est plus dur à relire dans un diff que du Python. Hop est plus simple pour quelqu'un qui ne code pas, Spark est plus souple pour les gros volumes et la logique compliquée.

## Remarques

- Trino et Polaris sont à 0 replica. Pour les relancer il faut d'abord arrêter Hop (`kubectl scale deployment/hop-web --replicas=0`), puis `kubectl scale deployment trino-coordinator polaris --replicas=1` et `kubectl scale statefulset polaris-postgresql --replicas=1`.
- Les identifiants du Secret `hop-s3` sont temporaires. S'ils expirent, il faut relancer la partie Secret du script puis redémarrer le pod Hop, et réenregistrer le projet dans Hop Web (la config des projets n'est pas sur le PVC).
