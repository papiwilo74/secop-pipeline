{% set garantias %}fecha between date '2026-01-31' and date '2026-06-21'{% endset %}
select
    fecha::date as fecha,
    year(fecha) as anio,
    month(fecha) as mes,
    date_trunc('month', fecha)::date as inicio_mes,
    isodow(fecha) >= 6 as es_fin_de_semana,
    -- Ley 996 de 2005: contratación directa restringida antes de las presidenciales de 2026.
    {{ garantias }} as en_ley_de_garantias
from (
    select unnest(generate_series(
        (select date_trunc('year', min(fecha_firma)) from {{ ref('int_contratos_evaluados') }}),
        (select date_trunc('year', max(fecha_firma)) + interval 1 year - interval 1 day
         from {{ ref('int_contratos_evaluados') }}),
        interval 1 day
    )) as fecha
)
