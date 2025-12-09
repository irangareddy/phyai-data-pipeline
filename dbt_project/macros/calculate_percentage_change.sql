{% macro calculate_percentage_change(old_value, new_value) %}
    case
        when {{ old_value }} > 0 and {{ new_value }} is not null
        then (({{ new_value }} - {{ old_value }}) / {{ old_value }}) * 100
        else null
    end
{% endmacro %}