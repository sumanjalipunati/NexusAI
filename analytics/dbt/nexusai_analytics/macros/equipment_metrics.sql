{% macro equipment_metrics() %}
    round(air_temperature_k::numeric - 273.15, 2) as air_temperature_c,
    round(process_temperature_k::numeric - 273.15, 2) as process_temperature_c,
    round(process_temperature_k::numeric - air_temperature_k::numeric, 2) as temperature_difference_k,
    round(torque_nm::numeric * 2 * pi()::numeric * rotational_speed_rpm / 60000, 4)
        as mechanical_power_kw,
    -- Descriptive bins for synthetic data, not machine limits.
    case
        when tool_wear_min is null or tool_wear_min < 0 then null
        when tool_wear_min < 100 then '0-99'
        when tool_wear_min < 200 then '100-199'
        else '200+'
    end as tool_wear_band_min
{% endmacro %}
