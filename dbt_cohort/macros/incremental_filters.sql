{% macro filter_target_month(source_col='event_time', target_col=none) %}
    {% set tgt = target_col if target_col is not none else source_col %}
    {% if var('target_yyyymm', none) is not none %}
        AND toYYYYMM({{ source_col }}) = {{ var('target_yyyymm') }}
    {% elif is_incremental() %}
        AND toYYYYMM({{ source_col }}) NOT IN (
            SELECT DISTINCT toYYYYMM({{ tgt }}) FROM {{ this }}
        )
    {% endif %}
{% endmacro %}