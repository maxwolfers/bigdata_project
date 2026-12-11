-- Silver : typage, normalisation des gares, signalement et neutralisation des anomalies.
{{ config(materialized='external',
          location=var('bucket_root', 's3://' ~ env_var('KUBERNETES_NAMESPACE')) ~ '/silver/sncf/stg_regularite.parquet') }}

with src as (
    select * from {{ source('bronze', 'regularite_tgv') }}
),

typed as (
    select
        cast(strptime(trim(mois) || '-01', '%Y-%m-%d') as date)          as mois,
        upper(trim(service))                                              as service,
        upper(regexp_replace(trim(gare_depart), '\s+', ' ', 'g'))         as gare_depart,
        upper(regexp_replace(trim(gare_arrivee), '\s+', ' ', 'g'))        as gare_arrivee,
        try_cast(duree_moyenne_min as double)                             as duree_moyenne_min,
        try_cast(nb_prevus as integer)                                    as nb_prevus,
        try_cast(nb_annules as integer)                                   as nb_annules,
        try_cast(nb_retard_depart as integer)                             as nb_retard_depart,
        try_cast(nb_retard_arrivee as integer)                            as nb_retard_arrivee,
        try_cast(retard_moy_retardes_arrivee as double)                   as retard_moy_retardes_arrivee_brut,
        try_cast(retard_moy_tous_arrivee as double)                       as retard_moy_tous_arrivee_brut,
        try_cast(retard_moy_tous_depart as double)                        as retard_moy_tous_depart_brut,
        try_cast(nb_retard_15 as integer)                                 as nb_retard_15,
        try_cast(nb_retard_30 as integer)                                 as nb_retard_30,
        try_cast(nb_retard_60 as integer)                                 as nb_retard_60,
        try_cast(pct_cause_externe as double)                             as pct_cause_externe,
        try_cast(pct_cause_infrastructure as double)                      as pct_cause_infrastructure,
        try_cast(pct_cause_gestion_trafic as double)                      as pct_cause_gestion_trafic,
        try_cast(pct_cause_materiel_roulant as double)                    as pct_cause_materiel_roulant,
        try_cast(pct_cause_gestion_gare as double)                        as pct_cause_gestion_gare,
        try_cast(pct_cause_voyageurs as double)                           as pct_cause_voyageurs,
        nullif(trim(commentaire_annulations), '') is not null
          or nullif(trim(commentaire_retards_depart), '') is not null
          or nullif(trim(commentaire_retards_arrivee), '') is not null    as a_commentaire
    from src
),

flagged as (
    select
        *,
        coalesce(nb_prevus, 0) <= 0                                       as dq_aucun_train_prevu,
        nb_annules > nb_prevus                                            as dq_annules_sup_prevus,
        retard_moy_tous_arrivee_brut < 0 or retard_moy_tous_depart_brut < 0
          or retard_moy_retardes_arrivee_brut < 0                         as dq_retard_negatif,
        abs(pct_cause_externe + pct_cause_infrastructure + pct_cause_gestion_trafic
            + pct_cause_materiel_roulant + pct_cause_gestion_gare + pct_cause_voyageurs - 100) > 1
          and nb_retard_arrivee > 0                                       as dq_pct_causes_incoherent,
        row_number() over (partition by mois, service, gare_depart, gare_arrivee
                           order by nb_prevus desc nulls last)            as rang_doublon
    from typed
)

select
    mois,
    year(mois)                                                            as annee,
    service,
    gare_depart,
    gare_arrivee,
    gare_depart || ' -> ' || gare_arrivee                                 as liaison,
    duree_moyenne_min,
    nb_prevus,
    nb_annules,
    -- trains reellement partis : uniquement si la ligne est coherente
    case when not dq_aucun_train_prevu and not dq_annules_sup_prevus
         then nb_prevus - nb_annules end                                  as nb_circules,
    nb_retard_depart,
    nb_retard_arrivee,
    -- un retard moyen negatif n'a pas de sens physique : on le neutralise
    case when retard_moy_tous_arrivee_brut >= 0 then retard_moy_tous_arrivee_brut end
                                                                          as retard_moy_tous_arrivee,
    case when retard_moy_retardes_arrivee_brut >= 0 then retard_moy_retardes_arrivee_brut end
                                                                          as retard_moy_retardes_arrivee,
    nb_retard_15, nb_retard_30, nb_retard_60,
    pct_cause_externe, pct_cause_infrastructure, pct_cause_gestion_trafic,
    pct_cause_materiel_roulant, pct_cause_gestion_gare, pct_cause_voyageurs,
    a_commentaire,
    dq_aucun_train_prevu,
    dq_annules_sup_prevus,
    dq_retard_negatif,
    dq_pct_causes_incoherent,
    not (dq_aucun_train_prevu or dq_annules_sup_prevus)                   as est_exploitable
from flagged
where rang_doublon = 1
