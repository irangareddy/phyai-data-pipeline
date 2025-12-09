{{ config(materialized='view') }}

/*
Staging model for experimental exhaust temperature measurements
Processes real experimental data from Zenodo research dataset
*/

select
    "Height (U)" as height_u,
    "Z (m)" as z_position_m,
    "31 May Avg-Temp" as may_31_temp_c,
    "02 June Avg-Temp" as june_02_temp_c,
    "03 June Avg-Temp" as june_03_temp_c,
    zz as z_adjusted,
    'experimental' as data_source,
    'retrofitted' as design_type,
    case
        when "Height (U)" >= 34 then 'hot_zone'
        when "Height (U)" >= 26 then 'warm_zone'
        else 'cool_zone'
    end as thermal_zone,
    current_timestamp() as dbt_loaded_at
from {{ ref('exhaust_temp_experimental') }}
where "Height (U)" is not null