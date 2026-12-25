{% test projection_matches(model, original, fields) %}
-- Compare both directions, including duplicate counts and nullable fields.
{% set projection = fields | join(', ') %}
with missing as (
    select {{ projection }} from {{ original }}
    except all
    select {{ projection }} from {{ model }}
), extra as (
    select {{ projection }} from {{ model }}
    except all
    select {{ projection }} from {{ original }}
)
select * from missing
union all
select * from extra
{% endtest %}
