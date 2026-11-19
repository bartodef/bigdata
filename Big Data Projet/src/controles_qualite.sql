CREATE OR REPLACE TABLE controles AS
WITH texte AS (
    SELECT
        content[1] = chr(65279) AS bom,
        length(content) - length(replace(content, chr(10), '')) AS lignes_texte
    FROM read_text('{raw}')
),
doublons AS (
    SELECT count(*) OVER (PARTITION BY mois, gare_depart, gare_arrivee) AS n, mois
    FROM typee
),
causes AS (
    SELECT
        *,
        prct_cause_externe + prct_cause_infra + prct_cause_gestion_trafic
            + prct_cause_materiel_roulant + prct_cause_gestion_gare
            + prct_cause_prise_en_charge_voyageurs AS total
    FROM typee
    WHERE nb_train_prevu > 0
)
SELECT 1 AS id, 'lignes de texte du fichier brut' AS controle, (SELECT lignes_texte FROM texte) AS lignes, 'aucun' AS traitement
UNION ALL
SELECT 2, 'enregistrements lus par le lecteur CSV', count(*), 'aucun' FROM brut
UNION ALL
SELECT 3, 'commentaires sur plusieurs lignes', count(*), 'colonnes retirées'
FROM brut WHERE contains(coalesce(commentaires_retard_arrivee, ''), chr(10))
UNION ALL
SELECT 4, 'commentaires annulation et départ vides', count(*), 'colonnes retirées'
FROM brut WHERE coalesce(commentaire_annulation, '') = '' AND coalesce(commentaire_retards_depart, '') = ''
UNION ALL
SELECT 5, 'BOM UTF-8 dans l''en-tête', CASE WHEN (SELECT bom FROM texte) THEN 1 ELSE 0 END, 'colonnes renommées'
UNION ALL
SELECT 6, 'valeurs illisibles (conversion impossible)', count(*), 'aucun'
FROM typee
WHERE mois IS NULL OR nb_train_prevu IS NULL OR nb_annulation IS NULL OR nb_train_retard_arrivee IS NULL
    OR retard_moyen_arrivee IS NULL OR prct_cause_externe IS NULL
UNION ALL
SELECT 7, 'mois avec 0 train prévu', count(*), 'lignes retirées' FROM typee WHERE nb_train_prevu = 0
UNION ALL
SELECT 8, 'dont annulations > trains prévus', count(*), 'lignes retirées'
FROM typee WHERE nb_train_prevu = 0 AND nb_annulation > nb_train_prevu
UNION ALL
SELECT 9, 'doublons liaison et mois (2 services)', count(*), 'additionnés par liaison'
FROM doublons WHERE n > 1
UNION ALL
SELECT 10, 'retards > 30 et > 60 min incohérents', count(*), 'colonnes non utilisées'
FROM typee
WHERE nb_train_retard_sup_60 > nb_train_retard_sup_30 OR nb_train_retard_sup_30 < 0 OR nb_train_retard_sup_60 < 0
UNION ALL
SELECT 11, 'retards mais causes à 0 %', count(*), 'exclus du calcul des causes'
FROM causes WHERE nb_train_retard_arrivee > 0 AND total = 0
UNION ALL
SELECT 12, 'somme des causes loin de 100 %', count(*), 'parts recalculées'
FROM causes WHERE total > 0 AND abs(total - 100) > 1
UNION ALL
SELECT 13, 'plus de retards que de trains circulés', count(*), 'gardées'
FROM causes WHERE nb_train_retard_arrivee > nb_train_prevu - nb_annulation
UNION ALL
SELECT 14, 'retard moyen négatif (avance)', count(*), 'gardées'
FROM causes WHERE retard_moyen_tous_trains_arrivee < 0
UNION ALL
SELECT 15, 'lignes gardées dans silver', count(*), '' FROM silver
ORDER BY id;
