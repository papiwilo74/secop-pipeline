-- Las 10 entidades que más contratan por año y departamento. Incluye los totales: año 0 = todos
-- los años y 'Todo el país' = todos los departamentos.
with base as (
    select
        year(f.fecha_firma) as anio,
        coalesce(d.departamento, 'Sin departamento') as departamento,
        e.entidad,
        f.valor_cop
    from {{ ref('fct_contratos') }} as f
    inner join {{ ref('dim_entidad') }} as e using (codigo_entidad)
    left join {{ ref('dim_departamento') }} as d on f.codigo_departamento = d.codigo_dane
)

select
    case when grouping(anio) = 1 then 0 else anio end as anio,
    case when grouping(departamento) = 1 then 'Todo el país' else departamento end as departamento,
    entidad,
    count(*) as contratos,
    sum(valor_cop) as valor_cop
from base
group by grouping sets (
    (anio, departamento, entidad), (anio, entidad), (departamento, entidad), (entidad)
)
qualify row_number() over (
    partition by grouping(anio), anio, grouping(departamento), departamento
    order by sum(valor_cop) desc, entidad
) <= 10
