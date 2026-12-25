select {{ scoped_key('product', ['source_id','product_id']) }} as product_key,
       source_id, product_id, product_type, population, is_synthetic
from {{ ref('stg_core__products') }}
