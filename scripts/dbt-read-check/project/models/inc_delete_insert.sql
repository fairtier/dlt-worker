-- Each run takes the source's newest batch; a changed row arrives with a new
-- batch and replaces its earlier version by id, which writes a delete.
{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='id') }}
select id, g, h, v, batch from {{ source('raw', 'src') }}
{% if is_incremental() %}
where batch > (select max(batch) from {{ this }})
{% endif %}
