CREATE OR REPLACE TABLE gold_annuel AS
SELECT
    annee,
    count(DISTINCT mois) AS nb_mois,
    count(DISTINCT gare_depart || ' > ' || gare_arrivee) AS nb_liaisons,
    sum(nb_train_prevu)::BIGINT AS trains_prevus,
    sum(nb_annulation)::BIGINT AS trains_annules,
    sum(nb_train_circule)::BIGINT AS trains_circules,
    sum(nb_train_retard_arrivee)::BIGINT AS trains_retard_arrivee,
    round(100.0 * sum(nb_train_retard_arrivee) / sum(nb_train_circule), 2) AS taux_retard_pct,
    round(100.0 * sum(nb_annulation) / sum(nb_train_prevu), 2) AS taux_annulation_pct,
    round(sum(retard_moyen_arrivee * nb_train_retard_arrivee) / sum(nb_train_retard_arrivee), 1) AS retard_moyen_min,
    round(100 * sum(prct_cause_externe * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0)
        / sum(prct_causes_total * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0), 1) AS part_externe_pct,
    round(100 * sum(prct_cause_infra * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0)
        / sum(prct_causes_total * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0), 1) AS part_infra_pct,
    round(100 * sum(prct_cause_gestion_trafic * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0)
        / sum(prct_causes_total * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0), 1) AS part_trafic_pct,
    round(100 * sum(prct_cause_materiel_roulant * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0)
        / sum(prct_causes_total * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0), 1) AS part_materiel_pct,
    round(100 * sum(prct_cause_gestion_gare * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0)
        / sum(prct_causes_total * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0), 1) AS part_gare_pct,
    round(100 * sum(prct_cause_prise_en_charge_voyageurs * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0)
        / sum(prct_causes_total * nb_train_retard_arrivee) FILTER (WHERE prct_causes_total > 0), 1) AS part_voyageurs_pct
FROM silver
GROUP BY annee
ORDER BY annee;
