{% macro get_thermal_efficiency(temp_diff_col, flow_rate_col) %}
    case
        when {{ flow_rate_col }} > 0 and {{ temp_diff_col }} is not null
        then {{ temp_diff_col }} / {{ flow_rate_col }}
        else null
    end
{% endmacro %}