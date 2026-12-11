-- Les trains circules en gold doivent egaler ceux des lignes exploitables en silver.
with s as (select sum(nb_circules) as n from {{ ref('stg_regularite') }} where est_exploitable),
     g as (select sum(nb_circules) as n from {{ ref('gold_liaison_annee') }})
select * from s, g where s.n <> g.n
