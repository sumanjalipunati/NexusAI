-- Repetition, delimiters, case, source scope and domain separation.
with examples(a,b) as (values ('1','23'),('12','3'),('a:b','c'),('a','b:c'),
                             ('A','same'),('a','same'),('2','23')),
keys as (
    select {{ scoped_key('product', ['a','b']) }} as p,
           {{ scoped_key('observation', ['a','b']) }} as o
    from examples
)
select 'key collision' from keys
having count(distinct lower(p)) <> 7 or count(distinct lower(o)) <> 7
    or bool_or(p = o)
    or min(p) filter (where p = 'product:31:3233') is null
