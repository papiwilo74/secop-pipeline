{{ config(**incremental_por_mes()) }}

-- Tabla de hechos: una fila por contrato firmado con valor creíble.
with por_procesar as (
    select *
    from {{ ref('int_contratos_evaluados') }} as evaluados
    where motivo_cuarentena is null
        and {{ mes_por_procesar('evaluados') }}
)

select
    c.id_contrato,
    c.mes,
    c.id_proceso,
    c.fecha_firma,
    c.codigo_entidad,
    c.codigo_proveedor,
    d.codigo_dane as codigo_departamento,

    c.estado,
    c.tipo_contrato,
    c.modalidad,
    c.fecha_inicio,
    c.fecha_fin,
    c.dias_adicionados,

    c.valor_cop,
    c.pagado_cop,
    t.cop_por_usd,
    (c.valor_cop / t.cop_por_usd)::decimal(20, 2) as valor_usd,

    c.tiene_fechas_invertidas,
    c.pagado_supera_valor,
    c.actualizado_en,
    c.extraido_en
from por_procesar as c
left join {{ ref('stg_trm') }} as t
    on c.fecha_firma between t.vigente_desde and t.vigente_hasta
left join {{ ref('dim_departamento') }} as d
    on {{ clave_texto('c.departamento') }} = {{ clave_texto('d.departamento') }}
