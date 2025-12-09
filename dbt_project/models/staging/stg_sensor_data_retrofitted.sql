{{
    config(
        materialized='view',
        tags=['staging', 'sensor_data']
    )
}}

with source_data as (
    select * from {{ source('raw_data', 'sensor_data_retrofitted') }}
),

cleaned_data as (
    select
        -- Parse timestamp
        try_to_timestamp(timestamp) as measurement_timestamp,

        -- Clean and standardize sensor readings
        "Supply Air Temperature" as supply_air_temp_celsius,
        "Return Air Temperature" as return_air_temp_celsius,
        "Chilled Water Flow Rate" as chilled_water_flow_rate,
        "Chilled Water Valve" as chilled_water_valve_position,
        "Fan Speed" as fan_speed_rpm,

        -- Temperature readings from specific cabin locations
        "Temperature (Cabin 3 - Back - 34U)" as temp_cabin3_back_34u,
        "Temperature (Cabin 3 - Back - 32U)" as temp_cabin3_back_32u,
        "Temperature (Cabin 3 - Back - 30U)" as temp_cabin3_back_30u,
        "Temperature (Cabin 3 - Back - 28U)" as temp_cabin3_back_28u,

        -- Metadata
        'retrofitted' as design_type,
        current_timestamp() as dbt_loaded_at
    from source_data
    where timestamp is not null
)

select * from cleaned_data