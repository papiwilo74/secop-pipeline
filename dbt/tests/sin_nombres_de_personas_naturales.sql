-- Privacidad: el nombre solo puede aparecer cuando el proveedor se identifica con NIT.
select *
from {{ ref('stg_contratos') }}
where not coalesce(proveedor_es_empresa, false) and proveedor <> 'PERSONA NATURAL'
