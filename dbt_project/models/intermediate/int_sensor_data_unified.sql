{{
    config(
        materialized='view',
        tags=['intermediate', 'unified']
    )
}}

with previous_sensors as (
    select
        measurement_timestamp,
        supply_air_temp_celsius,
        return_air_temp_celsius,
        chilled_water_flow_rate,
        chilled_water_valve_position,
        fan_speed_rpm,
        temp_cabin3_back_34u,
        temp_cabin3_back_32u,
        temp_cabin3_back_30u,
        temp_cabin3_back_28u,
        design_type,
        dbt_loaded_at
    from {{ ref('stg_sensor_data_previous') }}
),

retrofitted_sensors as (
    select
        measurement_timestamp,
        supply_air_temp_celsius,
        return_air_temp_celsius,
        chilled_water_flow_rate,
        chilled_water_valve_position,
        fan_speed_rpm,
        temp_cabin3_back_34u,
        temp_cabin3_back_32u,
        temp_cabin3_back_30u,
        temp_cabin3_back_28u,
        design_type,
        dbt_loaded_at
    from {{ ref('stg_sensor_data_retrofitted') }}
),

unified_data as (
    select * from previous_sensors
    union all
    select * from retrofitted_sensors
),

enriched_data as (
    select
        *,
        -- Calculate temperature differences
        (return_air_temp_celsius - supply_air_temp_celsius) as temp_differential,

        -- Calculate average cabin temperature
        (temp_cabin3_back_34u + temp_cabin3_back_32u +
         temp_cabin3_back_30u + temp_cabin3_back_28u) / 4 as avg_cabin_temp,

        -- Calculate efficiency metrics
        case
            when chilled_water_flow_rate > 0
            then temp_differential / chilled_water_flow_rate
            else null
        end as thermal_efficiency_ratio,

        -- Extract date components for analysis
        date(measurement_timestamp) as measurement_date,
        hour(measurement_timestamp) as measurement_hour,
        dayofweek(measurement_timestamp) as day_of_week,

        -- Calculate running averages (window functions)
        avg(supply_air_temp_celsius) over (
            partition by design_type
            order by measurement_timestamp
            rows between 10 preceding and current row
        ) as supply_temp_moving_avg,

        avg(return_air_temp_celsius) over (
            partition by design_type
            order by measurement_timestamp
            rows between 10 preceding and current row
        ) as return_temp_moving_avg

    from unified_data
    where measurement_timestamp is not null
)

select * from enriched_data