CREATE OR REPLACE TABLE gold_liaisons AS
WITH base AS (
    SELECT *
    FROM silver
    WHERE annee BETWEEN {annee_debut} AND {annee_fin}
),
agregat AS (
    SELECT
        gare_depart,
        gare_arrivee,
        count(DISTINCT mois) AS nb_mois,
        sum(nb_train_prevu)::BIGINT AS trains_prevus,
        sum(nb_annulation)::BIGINT AS trains_annules,
        sum(nb_train_circule)::BIGINT AS trains_circules,
        sum(nb_train_retard_arrivee)::BIGINT AS trains_retard_arrivee,
        sum(retard_moyen_arrivee * nb_train_retard_arrivee) / nullif(sum(nb_train_retard_arrivee), 0) AS retard_moyen,
        sum(prct_cause_externe * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0) AS c_externe,
        sum(prct_cause_infra * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0) AS c_infra,
        sum(prct_cause_gestion_trafic * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0) AS c_trafic,
        sum(prct_cause_materiel_roulant * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0) AS c_materiel,
        sum(prct_cause_gestion_gare * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0) AS c_gare,
        sum(prct_cause_prise_en_charge_voyageurs * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0) AS c_voyageurs,
        sum(prct_causes_total * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0) AS c_total
    FROM base
    GROUP BY gare_depart, gare_arrivee
)
SELECT
    row_number() OVER (ORDER BY trains_retard_arrivee / trains_circules DESC) AS rang,
    gare_depart || ' > ' || gare_arrivee AS liaison,
    gare_depart,
    gare_arrivee,
    nb_mois,
    trains_prevus,
    trains_annules,
    trains_circules,
    trains_retard_arrivee,
    round(100.0 * trains_retard_arrivee / trains_circules, 2) AS taux_retard_pct,
    round(100.0 * trains_annules / trains_prevus, 2) AS taux_annulation_pct,
    round(retard_moyen, 1) AS retard_moyen_min,
    CASE greatest(c_externe, c_infra, c_trafic, c_materiel, c_gare, c_voyageurs)
        WHEN c_externe THEN 'externes'
        WHEN c_infra THEN 'infrastructure'
        WHEN c_trafic THEN 'gestion trafic'
        WHEN c_materiel THEN 'matériel roulant'
        WHEN c_gare THEN 'gestion en gare'
        WHEN c_voyageurs THEN 'voyageurs'
    END AS cause_principale,
    round(100 * greatest(c_externe, c_infra, c_trafic, c_materiel, c_gare, c_voyageurs) / c_total, 1) AS part_cause_principale_pct,
    round(100 * c_externe / c_total, 1) AS part_externe_pct,
    round(100 * c_infra / c_total, 1) AS part_infra_pct,
    round(100 * c_trafic / c_total, 1) AS part_trafic_pct,
    round(100 * c_materiel / c_total, 1) AS part_materiel_pct,
    round(100 * c_gare / c_total, 1) AS part_gare_pct,
    round(100 * c_voyageurs / c_total, 1) AS part_voyageurs_pct
FROM agregat
WHERE trains_circules >= {min_trains}
ORDER BY rang;
