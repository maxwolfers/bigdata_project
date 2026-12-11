-- Gold : taux de retard a l'arrivee et cause dominante par liaison et par annee.
{{ config(materialized='external',
          location=var('bucket_root', 's3://' ~ env_var('KUBERNETES_NAMESPACE')) ~ '/gold/sncf/gold_liaison_annee.parquet') }}

with base as (
    select * from {{ ref('stg_regularite') }} where est_exploitable
),

agg as (
    select
        service, liaison, gare_depart, gare_arrivee, annee,
        count(*)                                   as nb_mois,
        sum(nb_prevus)                             as nb_prevus,
        sum(nb_annules)                            as nb_annules,
        sum(nb_circules)                           as nb_circules,
        sum(nb_retard_arrivee)                     as nb_retard_arrivee,
        sum(nb_retard_15)                          as nb_retard_15,
        -- part de chaque cause, ponderee par le nombre de trains en retard du mois
        sum(pct_cause_externe          * nb_retard_arrivee) / nullif(sum(nb_retard_arrivee), 0) as part_externe,
        sum(pct_cause_infrastructure   * nb_retard_arrivee) / nullif(sum(nb_retard_arrivee), 0) as part_infrastructure,
        sum(pct_cause_gestion_trafic   * nb_retard_arrivee) / nullif(sum(nb_retard_arrivee), 0) as part_gestion_trafic,
        sum(pct_cause_materiel_roulant * nb_retard_arrivee) / nullif(sum(nb_retard_arrivee), 0) as part_materiel_roulant,
        sum(pct_cause_gestion_gare     * nb_retard_arrivee) / nullif(sum(nb_retard_arrivee), 0) as part_gestion_gare,
        sum(pct_cause_voyageurs        * nb_retard_arrivee) / nullif(sum(nb_retard_arrivee), 0) as part_voyageurs
    from base
    group by all
)

select
    *,
    round(nb_retard_arrivee / nullif(nb_circules, 0), 4)   as taux_retard_arrivee,
    round(nb_annules / nullif(nb_prevus, 0), 4)            as taux_annulation,
    case greatest(part_externe, part_infrastructure, part_gestion_trafic,
                  part_materiel_roulant, part_gestion_gare, part_voyageurs)
        when part_externe          then 'externe'
        when part_infrastructure   then 'infrastructure'
        when part_gestion_trafic   then 'gestion_trafic'
        when part_materiel_roulant then 'materiel_roulant'
        when part_gestion_gare     then 'gestion_gare'
        when part_voyageurs        then 'voyageurs'
    end                                                    as cause_dominante
from agg
