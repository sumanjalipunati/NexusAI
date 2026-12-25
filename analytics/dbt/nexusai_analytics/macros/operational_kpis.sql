{% macro operational_kpis() %}
    count(o.observation_key) as observations,
    count(o.machine_failure) as known_labels,
    count(o.observation_key) - count(o.machine_failure) as unknown_labels,
    count(*) filter (where o.machine_failure) as failures,
    round(100.0 * count(*) filter (where o.machine_failure)
          / nullif(count(o.machine_failure),0),2) as failure_rate_pct,
    sum(o.mechanical_power_kw) as power_sum_for_weighting,
    count(o.mechanical_power_kw) as power_samples,
    round(avg(o.mechanical_power_kw),4) as avg_power_kw
{% endmacro %}
