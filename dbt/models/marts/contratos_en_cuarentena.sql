-- Contratos excluidos de los totales, con el motivo, para que alguien los revise.
select
    id_contrato,
    motivo_cuarentena,
    entidad,
    departamento,
    modalidad,
    fecha_firma,
    valor_cop,
    pagado_cop
from {{ ref('int_contratos_evaluados') }}
where motivo_cuarentena is not null
