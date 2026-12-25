{# Delimit encoded components, including canonical integer and UUID text.
   A missing component propagates NULL and fails the required key test. #}
{% macro scoped_key(domain, fields) -%}
    ('{{ domain }}'
    {%- for field in fields %}
        || ':' || encode(convert_to(({{ field }})::text, 'UTF8'), 'hex')
    {%- endfor %})
{%- endmacro %}
