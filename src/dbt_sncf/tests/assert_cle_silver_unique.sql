-- Une seule ligne par mois, service et liaison dans la couche silver.
select mois, service, gare_depart, gare_arrivee, count(*) as n
from {{ ref('stg_regularite') }}
group by all
having count(*) > 1
