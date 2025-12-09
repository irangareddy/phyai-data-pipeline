{{ config(materialized='view') }}

/*
Staging model for thermal measurement data from Zenodo research dataset
Processes actual experimental thermal efficiency data from both designs
*/

with previous_thermal as (
    select
        result as temperature_celsius,
        arc_length,
        'previous' as design_type,
        row_number() over (order by arc_length) as measurement_sequence,
        '2025-12-01'::date + (row_number() over (order by arc_length) / 100)::int as measurement_date,
        current_timestamp() as dbt_loaded_at
    from {{ ref('thermal_data_previous_design') }}
    where result is not null
),

retrofitted_thermal as (
    select
        result as temperature_celsius,
        arc_length,
        'retrofitted' as design_type,
        row_number() over (order by arc_length) as measurement_sequence,
        '2025-12-01'::date + (row_number() over (order by arc_length) / 100)::int as measurement_date,
        current_timestamp() as dbt_loaded_at
    from {{ ref('thermal_data_retrofitted_design') }}
    where result is not null
)

select * from previous_thermal
union all
select * from retrofitted_thermal