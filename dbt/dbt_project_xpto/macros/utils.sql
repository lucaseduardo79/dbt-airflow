{% macro handle_nulls(value, cast_type=None) %}
    case
        when {{ value }} in ('', 'nan', 'None') then null
        {% if cast_type is not none %}
        else {{ value }}::{{ cast_type }}
        {% else %}
        else {{ value }}
        {% endif %}
    end
{% endmacro %}
