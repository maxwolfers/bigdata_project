-- Nombre de lignes concernees par chaque probleme de qualite (utilise dans le rapport).
{{ config(materialized='external',
          location=var('bucket_root', 's3://' ~ env_var('KUBERNETES_NAMESPACE')) ~ '/silver/sncf/dq_rapport.parquet') }}

with b as (select count(*) as n from {{ source('bronze', 'regularite_tgv') }}),
     s as (select * from {{ ref('stg_regularite') }})
select 'lignes_bronze'               as controle, (select n from b)                              as nb_lignes union all
select 'lignes_silver',              count(*)                                                   from s union all
select 'doublons_supprimes',         (select n from b) - (select count(*) from s)                        union all
select 'aucun_train_prevu',          count(*) filter (where dq_aucun_train_prevu)               from s union all
select 'annules_superieurs_prevus',  count(*) filter (where dq_annules_sup_prevus)              from s union all
select 'retard_moyen_negatif',       count(*) filter (where dq_retard_negatif)                  from s union all
select 'pct_causes_somme_diff_100',  count(*) filter (where dq_pct_causes_incoherent)           from s union all
select 'lignes_avec_commentaire',    count(*) filter (where a_commentaire)                      from s union all
select 'lignes_exclues_des_taux',    count(*) filter (where not est_exploitable)                from s
