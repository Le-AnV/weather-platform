{#
  Override dbt's default schema concatenation so custom schemas (`staging`,
  `intermediate`, `marts`, `snapshots`) are used verbatim without a `public_`
  prefix. This keeps `search_path = public, marts` and legacy Flask queries aligned.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set default_schema = target.schema -%}
    {%- if custom_schema_name is none -%}
        {{ default_schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
