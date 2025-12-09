{{ config(materialized='table') }}

/*
Enhanced thermal efficiency analysis using actual Zenodo research data
Compares previous vs retrofitted designs using real experimental measurements
Based on: Kuzay et al. (2022) - Retrofitting of an air-cooled data center for energy efficiency
*/

with thermal_summary as (
    select
        design_type,
        measurement_date,
        avg(temperature_celsius) as avg_temperature,
        min(temperature_celsius) as min_temperature,
        max(temperature_celsius) as max_temperature,
        stddev(temperature_celsius) as temp_std_dev,
        count(*) as measurement_count,
        avg(arc_length) as avg_arc_length
    from {{ ref('stg_thermal_measurements') }}
    group by design_type, measurement_date
),

equipment_power_summary as (
    select
        design_type,
        count(*) as total_equipment,
        sum(power_consumption_w) as total_power_w,
        avg(power_consumption_w) as avg_power_per_unit,
        sum(case when equipment_type = 'ITEquipment' then power_consumption_w else 0 end) as it_equipment_power_w,
        sum(case when equipment_type = 'CoolingEquipment' then power_consumption_w else 0 end) as cooling_equipment_power_w
    from {{ ref('stg_layout_data') }}
    where power_consumption_w > 0
    group by design_type
),

thermal_comparison as (
    select
        ts.measurement_date,
        ts.design_type,
        ts.avg_temperature,
        ts.min_temperature,
        ts.max_temperature,
        ts.temp_std_dev,
        ts.measurement_count,
        eps.total_equipment,
        eps.total_power_w,
        eps.avg_power_per_unit,
        eps.it_equipment_power_w,
        eps.cooling_equipment_power_w,

        -- Calculate thermal efficiency metrics
        case
            when ts.temp_std_dev > 0 then ts.avg_temperature / ts.temp_std_dev
            else null
        end as thermal_stability_ratio,

        -- Power usage effectiveness indicators
        case
            when eps.it_equipment_power_w > 0 then eps.cooling_equipment_power_w / eps.it_equipment_power_w
            else null
        end as cooling_to_it_power_ratio
    from thermal_summary ts
    left join equipment_power_summary eps on ts.design_type = eps.design_type
)

select
    tc.measurement_date,

    -- Previous design metrics
    prev.avg_temperature as previous_avg_temp_c,
    prev.temp_std_dev as previous_temp_std_dev,
    prev.total_power_w as previous_total_power_w,
    prev.thermal_stability_ratio as previous_thermal_stability,
    prev.cooling_to_it_power_ratio as previous_cooling_ratio,

    -- Retrofitted design metrics
    retro.avg_temperature as retrofitted_avg_temp_c,
    retro.temp_std_dev as retrofitted_temp_std_dev,
    retro.total_power_w as retrofitted_total_power_w,
    retro.thermal_stability_ratio as retrofitted_thermal_stability,
    retro.cooling_to_it_power_ratio as retrofitted_cooling_ratio,

    -- Improvement calculations (research validation)
    case
        when prev.avg_temperature > 0 then
            ((prev.avg_temperature - retro.avg_temperature) / prev.avg_temperature) * 100
        else null
    end as temperature_improvement_pct,

    case
        when prev.total_power_w > 0 then
            ((prev.total_power_w - retro.total_power_w) / prev.total_power_w) * 100
        else null
    end as power_reduction_pct,

    case
        when prev.temp_std_dev > 0 and retro.temp_std_dev > 0 then
            ((prev.temp_std_dev - retro.temp_std_dev) / prev.temp_std_dev) * 100
        else null
    end as stability_improvement_pct,

    -- Research insights
    abs(prev.avg_temperature - retro.avg_temperature) as absolute_temp_reduction_c,
    abs(prev.total_power_w - retro.total_power_w) as absolute_power_reduction_w,

    -- Data quality metrics
    prev.measurement_count as previous_measurements,
    retro.measurement_count as retrofitted_measurements,

    current_timestamp() as dbt_loaded_at

from (select distinct measurement_date from thermal_comparison) dates
left join thermal_comparison prev on dates.measurement_date = prev.measurement_date and prev.design_type = 'previous'
left join thermal_comparison retro on dates.measurement_date = retro.measurement_date and retro.design_type = 'retrofitted'
where prev.measurement_date is not null or retro.measurement_date is not null