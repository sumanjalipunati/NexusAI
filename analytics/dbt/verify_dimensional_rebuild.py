"""Compare exact natural-to-surrogate mappings around a full internal dbt build.

Use on a stable local input population. A source change between reads also
fails the comparison and must be investigated separately from key drift.
"""
from build_staging import main as build
from wp73_access import DBT, connection, require


def mappings():
    queries = {
        "products": "select source_id, product_id, product_key from dbt_marts.dim_product",
        "observations": """select source_id, observation_id, observation_key
                           from dbt_marts.fct_equipment_observations""",
        "equipment": """select source_system, simulation_run_id, equipment_id, equipment_key
                        from dbt_marts.dim_equipment""",
    }
    result = {}
    with connection(DBT) as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        for label, query in queries.items():
            cur.execute(query)
            result[label] = sorted(cur.fetchall())
    return result


if __name__ == "__main__":
    before = mappings()
    build()
    after = mappings()
    for name in before:
        require(before[name] == after[name], "Changed keys or population for " + name)
        print(name, len(after[name]), "unchanged mappings")
