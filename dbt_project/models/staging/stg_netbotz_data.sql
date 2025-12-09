{{
    config(
        materialized='view',
        tags=['staging', 'environmental']
    )
}}

with previous_data as (
    select
        try_to_timestamp(timestamp) as measurement_timestamp,
        temperature,
        humidity,
        'previous' as design_type,
        current_timestamp() as dbt_loaded_at
    from {{ source('raw_data', 'netbotz_data_previous') }}
    where timestamp is not null
),

retrofitted_data as (
    select
        try_to_timestamp(timestamp) as measurement_timestamp,
        temperature,
        humidity,
        'retrofitted' as design_type,
        current_timestamp() as dbt_loaded_at
    from {{ source('raw_data', 'netbotz_data_retrofitted') }}
    where timestamp is not null
),

combined_data as (
    select * from previous_data
    union all
    select * from retrofitted_data
)

select * from combined_data