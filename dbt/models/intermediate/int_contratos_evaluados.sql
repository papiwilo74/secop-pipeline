{{ config(**incremental_por_mes()) }}

-- Aplica las reglas de calidad. Un contrato con valor no creíble no se borra: queda marcado con el
-- motivo, sale de los totales y se puede consultar en `contratos_en_cuarentena`.
select
    *,
    case
        when valor_cop is null then 'valor ilegible'
        when valor_cop < 0 then 'valor negativo'
        when valor_cop > {{ var('valor_maximo_creible') }} then 'valor superior al máximo creíble'
        when modalidad = 'Mínima cuantía' and valor_cop > {{ var('tope_minima_cuantia') }}
            then 'mínima cuantía muy por encima del tope legal'
    end as motivo_cuarentena,
    fecha_fin < fecha_inicio as tiene_fechas_invertidas,
    pagado_cop > valor_cop as pagado_supera_valor
from {{ ref('stg_contratos') }} as nuevos
where {{ mes_por_procesar('nuevos') }}
