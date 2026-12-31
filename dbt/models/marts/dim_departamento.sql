select codigo_dane, departamento
from {{ ref('stg_departamentos') }}
