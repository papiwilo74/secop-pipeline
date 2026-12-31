-- La TRM rige por intervalos: la del viernes cubre también sábado, domingo y festivos.
select
    vigenciadesde::timestamp::date as vigente_desde,
    vigenciahasta::timestamp::date as vigente_hasta,
    valor::decimal(10, 2) as cop_por_usd
from {{ source('bronce', 'trm') }}
