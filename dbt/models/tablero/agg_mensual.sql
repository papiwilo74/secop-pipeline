-- Alimenta los filtros del tablero: mes x departamento x forma de contratar.
select
    date_trunc('month', f.fecha_firma)::date as mes,
    coalesce(d.departamento, 'Sin departamento') as departamento,
    case
        when f.modalidad ilike 'contratación directa%' then 'Directa'
        when f.modalidad ilike '%régimen especial%' then 'Régimen especial'
        when f.modalidad = 'Mínima cuantía' then 'Mínima cuantía'
        else 'Licitación y otras'
    end as forma,
    count(*) as contratos,
    sum(f.valor_cop) as valor_cop,
    sum(f.valor_usd) as valor_usd
from {{ ref('fct_contratos') }} as f
left join {{ ref('dim_departamento') }} as d on f.codigo_departamento = d.codigo_dane
group by all
