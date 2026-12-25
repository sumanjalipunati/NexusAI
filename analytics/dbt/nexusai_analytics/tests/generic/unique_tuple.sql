{% test unique_tuple(model, fields) %}
select {{ fields | join(', ') }}
from {{ model }}
group by {{ fields | join(', ') }}
having count(*) > 1
{% endtest %}
