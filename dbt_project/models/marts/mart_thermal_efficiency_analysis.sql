{{
    config(
        materialized='table',
        tags=['marts', 'analytics', 'thermal_efficiency']
    )
}}

with base_data as (
    select * from {{ ref('int_sensor_data_unified') }}
),

daily_aggregates as (
    select
        measurement_date,
        design_type,

        -- Temperature metrics
        avg(supply_air_temp_celsius) as avg_supply_temp,
        avg(return_air_temp_celsius) as avg_return_temp,
        avg(temp_differential) as avg_temp_differential,
        avg(avg_cabin_temp) as avg_cabin_temp,

        -- Flow and valve metrics
        avg(chilled_water_flow_rate) as avg_flow_rate,
        avg(chilled_water_valve_position) as avg_valve_position,
        avg(fan_speed_rpm) as avg_fan_speed,

        -- Efficiency metrics
        avg(thermal_efficiency_ratio) as avg_thermal_efficiency,

        -- Variability metrics
        stddev(supply_air_temp_celsius) as supply_temp_stddev,
        stddev(return_air_temp_celsius) as return_temp_stddev,

        -- Min/Max for ranges
        min(supply_air_temp_celsius) as min_supply_temp,
        max(supply_air_temp_celsius) as max_supply_temp,
        min(return_air_temp_celsius) as min_return_temp,
        max(return_air_temp_celsius) as max_return_temp,

        -- Data quality metrics
        count(*) as total_readings,
        count(case when supply_air_temp_celsius is not null then 1 end) as valid_supply_readings,
        count(case when return_air_temp_celsius is not null then 1 end) as valid_return_readings

    from base_data
    group by measurement_date, design_type
),

comparative_analysis as (
    select
        measurement_date,

        -- Previous design metrics
        max(case when design_type = 'previous' then avg_supply_temp end) as prev_avg_supply_temp,
        max(case when design_type = 'previous' then avg_return_temp end) as prev_avg_return_temp,
        max(case when design_type = 'previous' then avg_thermal_efficiency end) as prev_thermal_efficiency,
        max(case when design_type = 'previous' then avg_flow_rate end) as prev_avg_flow_rate,

        -- Retrofitted design metrics
        max(case when design_type = 'retrofitted' then avg_supply_temp end) as retro_avg_supply_temp,
        max(case when design_type = 'retrofitted' then avg_return_temp end) as retro_avg_return_temp,
        max(case when design_type = 'retrofitted' then avg_thermal_efficiency end) as retro_thermal_efficiency,
        max(case when design_type = 'retrofitted' then avg_flow_rate end) as retro_avg_flow_rate

    from daily_aggregates
    group by measurement_date
),

efficiency_improvements as (
    select
        *,

        -- Calculate improvements (retrofitted vs previous)
        case
            when prev_thermal_efficiency > 0 and retro_thermal_efficiency > 0
            then ((retro_thermal_efficiency - prev_thermal_efficiency) / prev_thermal_efficiency) * 100
            else null
        end as thermal_efficiency_improvement_pct,

        case
            when prev_avg_flow_rate > 0 and retro_avg_flow_rate > 0
            then ((prev_avg_flow_rate - retro_avg_flow_rate) / prev_avg_flow_rate) * 100
            else null
        end as flow_rate_reduction_pct,

        -- Temperature stability improvements
        abs(retro_avg_supply_temp - retro_avg_return_temp) as retro_temp_stability,
        abs(prev_avg_supply_temp - prev_avg_return_temp) as prev_temp_stability,

        current_timestamp() as dbt_loaded_at

    from comparative_analysis
    where prev_avg_supply_temp is not null
       or retro_avg_supply_temp is not null
)

select * from efficiency_improvements
order by measurement_date desc