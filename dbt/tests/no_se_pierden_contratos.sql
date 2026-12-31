-- Todo contrato de bronce termina en la tabla de hechos o en cuarentena, exactamente una vez.
with conteos as (
    select
        (select count(*) from {{ source('bronce', 'contratos') }}) as bronce,
        (select count(*) from {{ ref('fct_contratos') }}) as hechos,
        (select count(*) from {{ ref('contratos_en_cuarentena') }}) as cuarentena
)

select * from conteos where bronce <> hechos + cuarentena
