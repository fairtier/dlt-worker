{#-
  Written into the worker's clone of the project by dlt-worker (dbt_project.py);
  never part of the repository.

  dbt-oss 2.0.15's duckdb__create_table_as (crates/dbt-loader/src/
  dbt_macro_assets/dbt-duckdb/macros/adapters.sql, Apache-2.0, dbt Labs), with
  one change: a table it creates in an Iceberg catalog gets the Iceberg
  property write.parquet.row-group-size. DuckDB 2.0's Iceberg writer otherwise
  buffers a 128 MB row group per thread and per concurrent model before it
  writes any of it (Iceberg's default write.parquet.row-group-size-bytes), with
  no setting to lower it, which a run with a few hundred MB of DuckDB memory
  can't hold. DuckDB 1.5 wrote 122,880-row row groups. Must follow
  DBT_VERSION in the Dockerfile.
-#}
{%- macro _dlt_worker_iceberg_options() -%}
with (__ICEBERG_OPTIONS__)
{%- endmacro %}

{% macro duckdb__create_table_as(temporary, relation, compiled_code, language='sql') -%}
  {# DIVERGENCE: adapter.build_catalog_relation is Fusion-only (see issue #10659).
     Under dbt-core (1.x) there is no catalog routing, so treat the target as a
     plain create-as-select target (stage-create-capable, non-iceberg). #}
  {%- set write_strategy = adapter.build_catalog_relation(config.model).duckdb_write_strategy if dbt_version.startswith('2.') else 'create_as_select' -%}
  {%- if language == 'sql' -%}
    {% set contract_config = config.get('contract') %}
    {% if contract_config.enforced %}
      {{ get_assert_columns_equivalent(compiled_code) }}
    {% endif %}
    {%- set sql_header = config.get('sql_header', none) -%}

    {{ sql_header if sql_header is not none }}

    {%- if not temporary and write_strategy == 'direct_create' %}
      {% if contract_config.enforced %}
        {#-- DuckDB doesnt support constraints on temp tables --#}
        create table
          {{ relation.include(database=True, schema=True) }}
        {{ get_table_columns_and_constraints() }} {{ _dlt_worker_iceberg_options() }};
        insert into {{ relation }} {{ get_column_names() }} (
          {{ get_select_subquery(compiled_code) }}
        );
      {% else %}
        {%- set columns = get_column_schema_from_query(compiled_code, sql_header) -%}
        {#-- These columns are derived from the SELECT, so they carry no `quote:`
             config of their own. Look the flag up by name in the model's yaml
             `columns:` block, matching `default__get_column_names`; unflagged
             columns are emitted bare rather than quoted unconditionally.
             `or {}` guards the lookups below when `columns:` is absent. --#}
        {%- set user_provided_columns = model['columns'] or {} -%}
        create table
          {{ relation.include(database=True, schema=True) }}
        (
          {% for col in columns -%}
            {%- set col_name = adapter.quote(col.name) if user_provided_columns.get(col.name, {}).get('quote') else col.name -%}
            {{ col_name }} {{ col.dtype }}{{ "," if not loop.last }}
          {% endfor -%}
        ) {{ _dlt_worker_iceberg_options() }};
        insert into {{ relation }} (
          {% for col in columns -%}
            {%- set col_name = adapter.quote(col.name) if user_provided_columns.get(col.name, {}).get('quote') else col.name -%}
            {{ col_name }}{{ "," if not loop.last }}
          {% endfor -%}
        ) (
          {{ compiled_code }}
        );
      {% endif %}
    {%- else %}
    create {% if temporary: -%}temporary{%- endif %} table
      {{ relation.include(database=(not temporary), schema=(not temporary)) }}
  {% if contract_config.enforced and not temporary %}
    {#-- DuckDB doesnt support constraints on temp tables --#}
    {{ get_table_columns_and_constraints() }} {% if write_strategy == 'direct_create_as_select' %}{{ _dlt_worker_iceberg_options() }}{% endif %};
    insert into {{ relation }} {{ get_column_names() }} (
      {{ get_select_subquery(compiled_code) }}
    );
  {% else %}
    {% if not temporary and write_strategy == 'direct_create_as_select' %}{{ _dlt_worker_iceberg_options() }}{% endif %}
    as (
      {{ compiled_code }}
    );
  {% endif %}
    {% endif %}
  {%- elif language == 'python' -%}
    {% if not temporary and write_strategy != 'create_as_select' %}
      {% do exceptions.raise_compiler_error("DuckDB Python models cannot materialize to an Iceberg catalog that requires create-then-insert writes. Use a SQL model.") %}
    {% endif %}
    {{ py_write_table(temporary=temporary, relation=relation, compiled_code=compiled_code) }}
  {%- else -%}
      {% do exceptions.raise_compiler_error("duckdb__create_table_as macro didn't get supported language, it got %s" % language) %}
  {%- endif -%}
{% endmacro %}
