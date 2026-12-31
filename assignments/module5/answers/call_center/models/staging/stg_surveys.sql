{# Config block at beginning to handle incremental loads #}

{{ 
    config(
    materialized='incremental',
    unique_key='survey_id',
    incremental_strategy='delete+insert',
    tags=["daily"]
    ) 
}}

with source as (
    select * 
    from {{ source('ingest_surveys', 'surveys') }}
    {% if is_incremental() %}
        where response_ts >= '{{ var("start_date") }}'
        and response_ts < '{{ var("end_date") }}'
    {% endif %}
  ),
  {# This is a good example to have students handle de-duplication here vs. in ingest #}
  latest_records as (
      select
        s.survey_id
        ,s.call_id
        ,s.agent_id
        ,s.customer_id
        ,s.sent_ts
        ,s.response_ts
        ,s.csat
        ,s.nps
        ,row_number() over (partition by s.survey_id order by dlt.inserted_at desc) as row_number
        ,now() as warehouse_updated_ts 

      from source as s

        inner join (
            select
                load_id
                ,inserted_at
            from {{ source('ingest_surveys', '_dlt_loads') }}
        ) as dlt
            on s._dlt_load_id = dlt.load_id
  )
  
  select
    survey_id
    ,call_id
    ,agent_id
    ,customer_id
    ,sent_ts
    ,response_ts
    ,csat
    ,nps
    ,warehouse_updated_ts

    from latest_records

    where
        row_number = 1
    