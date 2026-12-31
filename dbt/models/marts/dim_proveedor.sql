-- Las personas naturales aparecen sin nombre ni documento: se descartan desde la extracción.
select
    codigo_proveedor,
    proveedor,
    proveedor_es_empresa as es_empresa,
    proveedor_es_pyme as es_pyme
from {{ ref('int_contratos_evaluados') }}
where codigo_proveedor is not null
qualify row_number() over (
    partition by codigo_proveedor order by fecha_firma desc, id_contrato desc
) = 1
