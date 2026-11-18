CREATE OR REPLACE TABLE brut AS
SELECT *
FROM read_csv(
    '{raw}',
    delim = ';',
    quote = '"',
    header = true,
    all_varchar = true,
    names = [
        'date', 'service', 'gare_depart', 'gare_arrivee', 'duree_moyenne',
        'nb_train_prevu', 'nb_annulation', 'commentaire_annulation',
        'nb_train_depart_retard', 'retard_moyen_depart', 'retard_moyen_tous_trains_depart',
        'commentaire_retards_depart', 'nb_train_retard_arrivee', 'retard_moyen_arrivee',
        'retard_moyen_tous_trains_arrivee', 'commentaires_retard_arrivee',
        'nb_train_retard_sup_15', 'retard_moyen_trains_retard_sup15',
        'nb_train_retard_sup_30', 'nb_train_retard_sup_60',
        'prct_cause_externe', 'prct_cause_infra', 'prct_cause_gestion_trafic',
        'prct_cause_materiel_roulant', 'prct_cause_gestion_gare',
        'prct_cause_prise_en_charge_voyageurs'
    ]
);

CREATE OR REPLACE TABLE typee AS
SELECT
    TRY_CAST(strptime(date, '%Y-%m') AS DATE) AS mois,
    trim(service) AS service,
    upper(trim(gare_depart)) AS gare_depart,
    upper(trim(gare_arrivee)) AS gare_arrivee,
    TRY_CAST(duree_moyenne AS INTEGER) AS duree_moyenne,
    TRY_CAST(nb_train_prevu AS INTEGER) AS nb_train_prevu,
    TRY_CAST(nb_annulation AS INTEGER) AS nb_annulation,
    TRY_CAST(nb_train_depart_retard AS INTEGER) AS nb_train_depart_retard,
    TRY_CAST(nb_train_retard_arrivee AS INTEGER) AS nb_train_retard_arrivee,
    TRY_CAST(retard_moyen_arrivee AS DOUBLE) AS retard_moyen_arrivee,
    TRY_CAST(retard_moyen_tous_trains_arrivee AS DOUBLE) AS retard_moyen_tous_trains_arrivee,
    TRY_CAST(nb_train_retard_sup_15 AS INTEGER) AS nb_train_retard_sup_15,
    TRY_CAST(nb_train_retard_sup_30 AS INTEGER) AS nb_train_retard_sup_30,
    TRY_CAST(nb_train_retard_sup_60 AS INTEGER) AS nb_train_retard_sup_60,
    TRY_CAST(prct_cause_externe AS DOUBLE) AS prct_cause_externe,
    TRY_CAST(prct_cause_infra AS DOUBLE) AS prct_cause_infra,
    TRY_CAST(prct_cause_gestion_trafic AS DOUBLE) AS prct_cause_gestion_trafic,
    TRY_CAST(prct_cause_materiel_roulant AS DOUBLE) AS prct_cause_materiel_roulant,
    TRY_CAST(prct_cause_gestion_gare AS DOUBLE) AS prct_cause_gestion_gare,
    TRY_CAST(prct_cause_prise_en_charge_voyageurs AS DOUBLE) AS prct_cause_prise_en_charge_voyageurs,
    commentaire_annulation,
    commentaire_retards_depart,
    commentaires_retard_arrivee
FROM brut;

CREATE OR REPLACE TABLE silver AS
SELECT
    mois,
    year(mois) AS annee,
    service,
    gare_depart,
    gare_arrivee,
    duree_moyenne,
    nb_train_prevu,
    nb_annulation,
    nb_train_prevu - nb_annulation AS nb_train_circule,
    nb_train_depart_retard,
    nb_train_retard_arrivee,
    retard_moyen_arrivee,
    retard_moyen_tous_trains_arrivee,
    prct_cause_externe,
    prct_cause_infra,
    prct_cause_gestion_trafic,
    prct_cause_materiel_roulant,
    prct_cause_gestion_gare,
    prct_cause_prise_en_charge_voyageurs,
    prct_cause_externe + prct_cause_infra + prct_cause_gestion_trafic
        + prct_cause_materiel_roulant + prct_cause_gestion_gare
        + prct_cause_prise_en_charge_voyageurs AS prct_causes_total
FROM typee
WHERE nb_train_prevu > 0
ORDER BY mois, gare_depart, gare_arrivee, service;
