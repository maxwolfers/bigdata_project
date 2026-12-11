-- Les taux calcules en gold doivent rester dans [0, 1].
select *
from {{ ref('gold_liaison_annee') }}
where taux_retard_arrivee not between 0 and 1
   or taux_annulation not between 0 and 1
