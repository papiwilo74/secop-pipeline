-- Si SECOP trae un departamento que el DANE no reconoce, hay que enterarse.
select e.departamento, count(*) as contratos
from {{ ref('fct_contratos') }} as f
inner join {{ ref('int_contratos_evaluados') }} as e using (id_contrato)
where e.departamento is not null and f.codigo_departamento is null
group by e.departamento
