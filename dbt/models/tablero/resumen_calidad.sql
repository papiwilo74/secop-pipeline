-- Lo que un lector debe saber sobre los datos antes de creer en los totales.
select
    count(*) as contratos,
    count(*) filter (where motivo_cuarentena is not null) as en_cuarentena,
    sum(valor_cop) as valor_sin_depurar,
    sum(valor_cop) filter (where motivo_cuarentena is null) as valor_depurado,
    count(*) filter (where tiene_fechas_invertidas) as fechas_invertidas,
    count(*) filter (where pagado_supera_valor) as pagado_supera_valor,
    count(*) filter (where departamento is null) as sin_departamento,
    max(fecha_firma) as ultima_firma,
    max(extraido_en) as extraido_en
from {{ ref('int_contratos_evaluados') }}
