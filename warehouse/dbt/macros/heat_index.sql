{#
  Compute apparent heat index in degrees Celsius using the NOAA/Rothfusz regression
  when air temperature >= 27 C and relative humidity >= 40%. Otherwise return temp_c.
#}
{% macro calculate_heat_index_c(temp_c, humidity_pct) -%}
    CASE
        WHEN {{ temp_c }} IS NULL THEN NULL
        WHEN {{ humidity_pct }} IS NULL THEN {{ temp_c }}
        WHEN {{ temp_c }} < 27.0 OR {{ humidity_pct }} < 40.0 THEN {{ temp_c }}
        ELSE (
            (
                -42.379
                + 2.04901523 * (({{ temp_c }} * 9.0 / 5.0) + 32.0)
                + 10.14333127 * {{ humidity_pct }}
                - 0.22475541 * (({{ temp_c }} * 9.0 / 5.0) + 32.0) * {{ humidity_pct }}
                - 0.00683783 * POWER((({{ temp_c }} * 9.0 / 5.0) + 32.0), 2)
                - 0.05481717 * POWER({{ humidity_pct }}, 2)
                + 0.00122874 * POWER((({{ temp_c }} * 9.0 / 5.0) + 32.0), 2) * {{ humidity_pct }}
                + 0.00085282 * (({{ temp_c }} * 9.0 / 5.0) + 32.0) * POWER({{ humidity_pct }}, 2)
                - 0.00000199 * POWER((({{ temp_c }} * 9.0 / 5.0) + 32.0), 2) * POWER({{ humidity_pct }}, 2)
                - 32.0
            ) * 5.0 / 9.0
        )
    END
{%- endmacro %}
