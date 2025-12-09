{{ config(materialized='view') }}

/*
Staging model for equipment layout data from Zenodo research dataset
Combines both previous and retrofitted design layouts with standardized columns
*/

with previous_layout as (
    select
        rack as rack_number,
        "First Row" as first_row,
        height as height_u,
        type as equipment_type,
        model,
        "pwrConsumption" as power_consumption_w,
        q as q_value,
        rpm,
        condition as condition_status,
        'previous' as design_type,
        current_timestamp() as dbt_loaded_at
    from {{ ref('layout_previous_design') }}
),

retrofitted_layout as (
    select
        rack as rack_number,
        "First Row" as first_row,
        height as height_u,
        type as equipment_type,
        model,
        "pwrConsumption" as power_consumption_w,
        q as q_value,
        rpm,
        condition as condition_status,
        'retrofitted' as design_type,
        current_timestamp() as dbt_loaded_at
    from {{ ref('layout_retrofitted_design') }}
)

select * from previous_layout
union all
select * from retrofitted_layout