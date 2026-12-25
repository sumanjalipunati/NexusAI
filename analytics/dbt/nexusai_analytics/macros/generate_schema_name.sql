{# Use the pre-provisioned schema instead of dbt_staging_dbt_intermediate. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name in ('dbt_intermediate', 'dbt_marts') -%}
        {{ custom_schema_name }}
    {%- else -%}
        {{ default__generate_schema_name(custom_schema_name, node) }}
    {%- endif -%}
{%- endmacro %}
