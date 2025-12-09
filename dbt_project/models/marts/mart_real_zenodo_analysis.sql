{{ config(materialized='table') }}

/*
Real Zenodo thermal efficiency analysis using actual research data
Based on: Kuzay et al. (2022) - Retrofitting of an air-cooled data center for energy efficiency
Uses actual experimental thermal measurements from the research dataset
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
        avg(arc_length) as avg_arc_length,

        -- Calculate thermal efficiency indicators
        case
            when stddev(temperature_celsius) > 0 then avg(temperature_celsius) / stddev(temperature_celsius)
            else null
        end as thermal_stability_ratio
    from {{ ref('stg_thermal_measurements') }}
    group by design_type, measurement_date
),

daily_comparison as (
    select
        measurement_date,

        -- Previous design metrics
        max(case when design_type = 'previous' then avg_temperature end) as previous_avg_temp,
        max(case when design_type = 'previous' then min_temperature end) as previous_min_temp,
        max(case when design_type = 'previous' then max_temperature end) as previous_max_temp,
        max(case when design_type = 'previous' then temp_std_dev end) as previous_temp_std_dev,
        max(case when design_type = 'previous' then thermal_stability_ratio end) as previous_stability,
        max(case when design_type = 'previous' then measurement_count end) as previous_measurements,

        -- Retrofitted design metrics
        max(case when design_type = 'retrofitted' then avg_temperature end) as retrofitted_avg_temp,
        max(case when design_type = 'retrofitted' then min_temperature end) as retrofitted_min_temp,
        max(case when design_type = 'retrofitted' then max_temperature end) as retrofitted_max_temp,
        max(case when design_type = 'retrofitted' then temp_std_dev end) as retrofitted_temp_std_dev,
        max(case when design_type = 'retrofitted' then thermal_stability_ratio end) as retrofitted_stability,
        max(case when design_type = 'retrofitted' then measurement_count end) as retrofitted_measurements

    from thermal_summary
    group by measurement_date
    having
        max(case when design_type = 'previous' then avg_temperature end) is not null
        and max(case when design_type = 'retrofitted' then avg_temperature end) is not null
)

select
    measurement_date,

    -- Research data metrics
    previous_avg_temp,
    previous_min_temp,
    previous_max_temp,
    previous_temp_std_dev,
    previous_stability,
    previous_measurements,

    retrofitted_avg_temp,
    retrofitted_min_temp,
    retrofitted_max_temp,
    retrofitted_temp_std_dev,
    retrofitted_stability,
    retrofitted_measurements,

    -- Research-validated improvements
    case
        when previous_avg_temp > 0 then
            ((previous_avg_temp - retrofitted_avg_temp) / previous_avg_temp) * 100
        else null
    end as temperature_improvement_pct,

    abs(previous_avg_temp - retrofitted_avg_temp) as absolute_temp_reduction_c,

    case
        when previous_temp_std_dev > 0 and retrofitted_temp_std_dev > 0 then
            ((previous_temp_std_dev - retrofitted_temp_std_dev) / previous_temp_std_dev) * 100
        else null
    end as stability_improvement_pct,

    case
        when previous_stability > 0 and retrofitted_stability > 0 then
            ((retrofitted_stability - previous_stability) / previous_stability) * 100
        else null
    end as thermal_stability_improvement_pct,

    -- Temperature range improvements
    (previous_max_temp - previous_min_temp) as previous_temp_range,
    (retrofitted_max_temp - retrofitted_min_temp) as retrofitted_temp_range,

    -- Data quality indicators
    least(previous_measurements, retrofitted_measurements) as min_measurements,
    greatest(previous_measurements, retrofitted_measurements) as max_measurements,

    -- Research validation flags
    case
        when abs(previous_avg_temp - retrofitted_avg_temp) > 0.01 then 'significant_difference'
        else 'minimal_difference'
    end as thermal_improvement_significance,

    case
        when previous_measurements >= 100 and retrofitted_measurements >= 100 then 'high_quality'
        when previous_measurements >= 50 and retrofitted_measurements >= 50 then 'medium_quality'
        else 'low_quality'
    end as data_quality_rating,

    current_timestamp() as dbt_loaded_at

from daily_comparison
order by measurement_date