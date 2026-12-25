select failure_code, failure_name
from (values
    ('TWF', 'Tool wear'),
    ('HDF', 'Heat dissipation'),
    ('PWF', 'Power'),
    ('OSF', 'Overstrain'),
    ('RNF', 'Random')
) as codes(failure_code, failure_name)
