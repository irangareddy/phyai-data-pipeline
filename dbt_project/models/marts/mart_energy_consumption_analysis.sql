{{
    config(
        materialized='table',
        tags=['marts', 'analytics', 'energy']
    )
}}

with base_data as (
    select * from {{ ref('int_sensor_data_unified') }}
),

hourly_energy_metrics as (
    select
        measurement_date,
        measurement_hour,
        design_type,

        -- Energy-related calculations
        avg(fan_speed_rpm) as avg_fan_speed,
        avg(chilled_water_flow_rate) as avg_water_flow,
        avg(chilled_water_valve_position) as avg_valve_position,

        -- Approximate energy consumption (simplified model)
        -- Fan energy proportional to speed cubed
        avg(power(fan_speed_rpm / 1000.0, 3)) as normalized_fan_energy,

        -- Cooling energy proportional to flow rate and temperature differential
        avg(chilled_water_flow_rate * temp_differential) as cooling_load_proxy,

        -- System efficiency indicators
        avg(temp_differential / nullif(chilled_water_flow_rate, 0)) as thermal_efficiency,

        count(*) as readings_count

    from base_data
    where measurement_timestamp is not null
      and fan_speed_rpm is not null
      and chilled_water_flow_rate is not null
    group by measurement_date, measurement_hour, design_type
),

daily_energy_summary as (
    select
        measurement_date,
        design_type,

        -- Daily energy totals (approximated)
        sum(normalized_fan_energy) as daily_fan_energy,
        sum(cooling_load_proxy) as daily_cooling_load,
        avg(thermal_efficiency) as avg_daily_efficiency,

        -- Peak and off-peak analysis
        max(normalized_fan_energy) as peak_fan_energy,
        min(normalized_fan_energy) as min_fan_energy,

        -- Operating hours analysis
        count(*) as operating_hours,
        sum(case when normalized_fan_energy > 0.5 then 1 else 0 end) as high_load_hours,

        current_timestamp() as dbt_loaded_at

    from hourly_energy_metrics
    group by measurement_date, design_type
),

comparative_energy_analysis as (
    select
        measurement_date,

        -- Previous design metrics
        max(case when design_type = 'previous' then daily_fan_energy end) as prev_fan_energy,
        max(case when design_type = 'previous' then daily_cooling_load end) as prev_cooling_load,
        max(case when design_type = 'previous' then avg_daily_efficiency end) as prev_efficiency,

        -- Retrofitted design metrics
        max(case when design_type = 'retrofitted' then daily_fan_energy end) as retro_fan_energy,
        max(case when design_type = 'retrofitted' then daily_cooling_load end) as retro_cooling_load,
        max(case when design_type = 'retrofitted' then avg_daily_efficiency end) as retro_efficiency,

        -- Operating characteristics
        max(case when design_type = 'previous' then operating_hours end) as prev_operating_hours,
        max(case when design_type = 'retrofitted' then operating_hours end) as retro_operating_hours

    from daily_energy_summary
    group by measurement_date
),

energy_savings_analysis as (
    select
        *,

        -- Energy savings calculations
        case
            when prev_fan_energy > 0 and retro_fan_energy > 0
            then ((prev_fan_energy - retro_fan_energy) / prev_fan_energy) * 100
            else null
        end as fan_energy_savings_pct,

        case
            when prev_cooling_load > 0 and retro_cooling_load > 0
            then ((prev_cooling_load - retro_cooling_load) / prev_cooling_load) * 100
            else null
        end as cooling_load_reduction_pct,

        -- Efficiency improvements
        case
            when prev_efficiency > 0 and retro_efficiency > 0
            then ((retro_efficiency - prev_efficiency) / prev_efficiency) * 100
            else null
        end as efficiency_improvement_pct,

        -- Absolute savings
        (prev_fan_energy - retro_fan_energy) as absolute_fan_savings,
        (prev_cooling_load - retro_cooling_load) as absolute_cooling_savings

    from comparative_energy_analysis
    where (prev_fan_energy is not null and prev_fan_energy > 0)
       or (retro_fan_energy is not null and retro_fan_energy > 0)
)

select * from energy_savings_analysis
order by measurement_date desc