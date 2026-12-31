-- Un registro por contrato: tipos correctos, ausencias como NULL y categorías unificadas.
select
    id_contrato,
    mes,
    proceso_de_compra as id_proceso,

    codigo_entidad,
    nit_entidad,
    {{ texto_limpio('nombre_entidad') }} as entidad,
    {{ texto_limpio('orden') }} as orden,
    {{ texto_limpio('sector') }} as sector,
    {{ texto_limpio('rama') }} as rama,
    {{ texto_limpio('departamento') }} as departamento,
    {{ texto_limpio('ciudad') }} as ciudad,

    {{ texto_limpio('codigo_proveedor') }} as codigo_proveedor,
    nombre_proveedor as proveedor,
    tipodocproveedor = 'NIT' as proveedor_es_empresa,
    lower(es_pyme) = 'si' as proveedor_es_pyme,

    lower({{ texto_limpio('estado_contrato') }}) as estado,
    {{ texto_limpio('tipo_de_contrato') }} as tipo_contrato,
    {{ texto_limpio('modalidad_de_contratacion') }} as modalidad,

    try_cast(fecha_de_firma as timestamp)::date as fecha_firma,
    try_cast(fecha_de_inicio_del_contrato as timestamp)::date as fecha_inicio,
    try_cast(fecha_de_fin_del_contrato as timestamp)::date as fecha_fin,
    try_cast(ultima_actualizacion as timestamp) as actualizado_en,

    try_cast(valor_del_contrato as decimal(20, 2)) as valor_cop,
    try_cast(valor_pagado as decimal(20, 2)) as pagado_cop,
    try_cast(dias_adicionados as integer) as dias_adicionados,

    _extraido_en as extraido_en
from {{ source('bronce', 'contratos') }}
