-- Check reverse conversions within half a final decimal unit.
-- Isolated model checks, no grouping or merging across populations.
{% for name in ['int_equipment_measurements', 'int_streaming_event_metrics'] %}
select '{{ name }}' as failed_model
from {{ ref(name) }}
where scale(air_temperature_c) <> 2
   or scale(process_temperature_c) <> 2
   or scale(temperature_difference_k) <> 2
   or scale(mechanical_power_kw) <> 4
   or abs(air_temperature_c + 273.15 - air_temperature_k::numeric) > 0.005
   or abs(process_temperature_c + 273.15 - process_temperature_k::numeric) > 0.005
   or abs(temperature_difference_k + air_temperature_k::numeric
          - process_temperature_k::numeric) > 0.005
   or abs(mechanical_power_kw - torque_nm * rotational_speed_rpm * pi() / 30000) > 0.000050000001
   or tool_wear_band_min is distinct from case
       when tool_wear_min between 0 and 99 then '0-99'
       when tool_wear_min between 100 and 199 then '100-199'
       when tool_wear_min >= 200 then '200+'
   end
{% if not loop.last %}union all{% endif %}
{% endfor %}
