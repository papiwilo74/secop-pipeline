-- SECOP y el DANE escriben distinto dos departamentos; se unifican con el nombre de SECOP.
select distinct
    cod_dpto as codigo_dane,
    case cod_dpto
        when '11' then 'Distrito Capital de Bogotá'
        when '88' then 'San Andrés, Providencia y Santa Catalina'
        else {{ nombre_propio('dpto') }}
    end as departamento
from {{ source('bronce', 'divipola') }}
