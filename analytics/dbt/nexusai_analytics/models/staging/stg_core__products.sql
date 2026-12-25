-- One product per source and product ID.
select
    source_id,
    product_id,
    product_type,
    'synthetic_postgresql_batch'::text as population,
    true as is_synthetic
from {{ source('core', 'products') }}
