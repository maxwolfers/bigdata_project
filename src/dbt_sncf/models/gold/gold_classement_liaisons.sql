-- Gold : classement des liaisons sur toute la periode 2018-2026 (reponse a la question).
-- On ne classe que les liaisons ayant au moins 2000 trains circules pour eviter les petits effectifs.
{{ config(materialized='external',
          location=var('bucket_root', 's3://' ~ env_var('KUBERNETES_NAMESPACE')) ~ '/gold/sncf/gold_classement_liaisons.parquet') }}

with t as (
    select
        service, liaison,
        min(annee) as premiere_annee, max(annee) as derniere_annee,
        sum(nb_circules)       as nb_circules,
        sum(nb_retard_arrivee) as nb_retard_arrivee,
        sum(nb_annules)        as nb_annules,
        sum(nb_prevus)         as nb_prevus,
        sum(part_externe          * nb_retard_arrivee) as w_externe,
        sum(part_infrastructure   * nb_retard_arrivee) as w_infrastructure,
        sum(part_gestion_trafic   * nb_retard_arrivee) as w_gestion_trafic,
        sum(part_materiel_roulant * nb_retard_arrivee) as w_materiel_roulant,
        sum(part_gestion_gare     * nb_retard_arrivee) as w_gestion_gare,
        sum(part_voyageurs        * nb_retard_arrivee) as w_voyageurs
    from {{ ref('gold_liaison_annee') }}
    group by all
    having sum(nb_circules) >= 2000
)
select
    rank() over (order by nb_retard_arrivee / nb_circules desc) as rang,
    service, liaison, premiere_annee, derniere_annee,
    nb_circules, nb_retard_arrivee,
    round(nb_retard_arrivee / nb_circules, 4) as taux_retard_arrivee,
    round(nb_annules / nb_prevus, 4)          as taux_annulation,
    case greatest(w_externe, w_infrastructure, w_gestion_trafic, w_materiel_roulant, w_gestion_gare, w_voyageurs)
        when w_externe          then 'externe'
        when w_infrastructure   then 'infrastructure'
        when w_gestion_trafic   then 'gestion_trafic'
        when w_materiel_roulant then 'materiel_roulant'
        when w_gestion_gare     then 'gestion_gare'
        when w_voyageurs        then 'voyageurs'
    end as cause_dominante,
    round(greatest(w_externe, w_infrastructure, w_gestion_trafic, w_materiel_roulant, w_gestion_gare, w_voyageurs)
          / nullif(w_externe + w_infrastructure + w_gestion_trafic + w_materiel_roulant + w_gestion_gare + w_voyageurs, 0), 4)
          as part_cause_dominante
from t
order by rang
