{#
    Cross-database SQL helpers for weather models.

    PostgreSQL and BigQuery use different syntax for numeric precision
    and scale. Preserve PostgreSQL casts and explicitly round numeric
    values in BigQuery.
#}

{% macro weather_numeric(expression, precision, scale) -%}
    {%- if target.type == 'bigquery' -%}
        round(cast({{ expression }} as numeric), {{ scale }})
    {%- elif target.type == 'postgres' -%}
        cast({{ expression }} as numeric({{ precision }}, {{ scale }}))
    {%- else -%}
        {{ exceptions.raise_compiler_error(
            'weather_numeric: unsupported adapter ' ~ target.type
        ) }}
    {%- endif -%}
{%- endmacro %}

{#
    Add a time interval to a UTC timestamp.
    Supported units: hour, minute.
#}

{% macro weather_timestamp_add(expression, amount, unit) -%}
    {%- if unit not in ['hour', 'minute'] -%}
        {{ exceptions.raise_compiler_error(
            'weather_timestamp_add: unsupported unit ' ~ unit
        ) }}
    {%- endif -%}

    {%- if target.type == 'bigquery' -%}
        timestamp_add({{ expression }}, interval {{ amount }} {{ unit }})
    {%- elif target.type == 'postgres' -%}
        ({{ expression }} + interval '{{ amount }} {{ unit }}')
    {%- else -%}
        {{ exceptions.raise_compiler_error(
            'weather_timestamp_add: unsupported adapter ' ~ target.type
        ) }}
    {%- endif -%}
{%- endmacro %}

{#
    Truncate a UTC timestamp to the beginning of the hour.
#}

{% macro weather_hour_trunc(expression) -%}
    {%- if target.type == 'bigquery' -%}
        timestamp_trunc({{ expression }}, hour, 'UTC')
    {%- elif target.type == 'postgres' -%}
        date_trunc('hour', {{ expression }})
    {%- else -%}
        {{ exceptions.raise_compiler_error(
            'weather_hour_trunc: unsupported adapter ' ~ target.type
        ) }}
    {%- endif -%}
{%- endmacro %}

{#
    Calculate the signed difference between two UTC timestamps
    in seconds, preserving microsecond precision.
#}

{% macro weather_seconds_between(end_expression, start_expression) -%}
    {%- if target.type == 'bigquery' -%}
        (
            cast(
                timestamp_diff(
                    {{ end_expression }},
                    {{ start_expression }},
                    microsecond
                ) as numeric
            ) / 1000000
        )
    {%- elif target.type == 'postgres' -%}
        extract(epoch from ({{ end_expression }} - {{ start_expression }}))
    {%- else -%}
        {{ exceptions.raise_compiler_error(
            'weather_seconds_between: unsupported adapter ' ~ target.type
        ) }}
    {%- endif -%}
{%- endmacro %}

{#
    Convert wind direction from degrees to radians.
    Return a floating-point value for trigonometric calculations.
#}

{% macro weather_radians(expression) -%}
    {%- if target.type == 'bigquery' -%}
        (cast({{ expression }} as float64) * acos(-1.0) / 180.0)
    {%- elif target.type == 'postgres' -%}
        radians({{ expression }})
    {%- else -%}
        {{ exceptions.raise_compiler_error(
            'weather_radians: unsupported adapter ' ~ target.type
        ) }}
    {%- endif -%}
{%- endmacro %}
