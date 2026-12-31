{# La fuente escribe la ausencia de dato de muchas formas; todas pasan a NULL. #}
{% macro texto_limpio(columna) -%}
    case
        when lower(trim({{ columna }})) in
            ('', 'no definido', 'no d', 'sin descripcion', 'no aplica', 'n/a',
             'no aplica/no pertenece')
        then null
        else regexp_replace(trim({{ columna }}), '\s+', ' ', 'g')
    end
{%- endmacro %}

{# "NORTE DE SANTANDER" -> "Norte de Santander". #}
{% macro nombre_propio(columna) -%}
    list_aggregate(list_transform(
        string_split(lower({{ columna }}), ' '),
        lambda palabra: case
            when palabra in ('de', 'del', 'y') then palabra
            else upper(palabra[1]) || palabra[2:]
        end
    ), 'string_agg', ' ')
{%- endmacro %}

{# Clave para cruzar nombres: sin tildes, sin signos y en minúscula. #}
{% macro clave_texto(columna) -%}
    trim(regexp_replace(lower(strip_accents({{ columna }})), '[^a-z0-9]+', ' ', 'g'))
{%- endmacro %}
