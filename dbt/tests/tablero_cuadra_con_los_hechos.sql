-- El tablero no puede contar una historia distinta a la de la tabla de hechos.
select a.contratos, f.contratos as contratos_hechos, a.valor, f.valor as valor_hechos
from (select sum(contratos) as contratos, sum(valor_cop) as valor from {{ ref('agg_mensual') }}) as a
cross join (select count(*) as contratos, sum(valor_cop) as valor from {{ ref('fct_contratos') }}) as f
where a.contratos <> f.contratos or a.valor <> f.valor
