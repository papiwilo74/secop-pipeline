{# Usa el esquema tal cual (plata, oro) en lugar de main_plata, main_oro. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}
