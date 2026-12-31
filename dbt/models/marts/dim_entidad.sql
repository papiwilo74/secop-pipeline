-- Una fila por entidad compradora, con los atributos de su contrato más reciente.
select
    codigo_entidad,
    nit_entidad,
    entidad,
    orden,
    sector,
    rama
from {{ ref('int_contratos_evaluados') }}
qualify row_number() over (
    partition by codigo_entidad order by fecha_firma desc, id_contrato desc
) = 1
