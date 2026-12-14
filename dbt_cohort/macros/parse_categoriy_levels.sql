{% macro parse_category_levels(array_col='cats', max_levels=4) %}
    {% for i in range(1, max_levels + 1) %}
        if({{ array_col }}[{{ i }}] = '', 'unknown', {{ array_col }}[{{ i }}]) AS category_l{{ i }}{{ "," if not loop.last }}
    {% endfor %}
{% endmacro %}