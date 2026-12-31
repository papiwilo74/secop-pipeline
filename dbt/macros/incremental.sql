{# Los modelos grandes reemplazan meses completos: borran el mes que cambió y lo insertan de nuevo.
   Si cambia la lógica de un modelo, hay que rehacerlo con `dbt build --full-refresh`. #}
{% macro incremental_por_mes() -%}
    {{ return({
        'materialized': 'incremental',
        'incremental_strategy': 'delete+insert',
        'unique_key': 'mes',
        'on_schema_change': 'fail',
    }) }}
{%- endmacro %}

{# Un mes cambió si su hora de extracción no es la que ya está en la tabla. Se compara mes a mes, no
   contra el máximo global, porque los meses se descargan en paralelo y no terminan en orden. #}
{% macro mes_por_procesar(alias) -%}
    {% if is_incremental() -%}
    not exists (
        select 1
        from (select distinct mes, extraido_en from {{ this }}) as cargados
        where cargados.mes = {{ alias }}.mes and cargados.extraido_en = {{ alias }}.extraido_en
    )
    {%- else -%}
    true
    {%- endif %}
{%- endmacro %}
