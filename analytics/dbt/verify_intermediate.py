"""Execute deterministic SQL fixtures with a read-only dbt login, no TEMP tables."""
from collections import Counter
from decimal import Decimal
import json
from pathlib import Path
import re

import yaml
from psycopg2.extras import Json

from verify_baseline import PROJECT
from wp73_access import DBT, connection, require


def verify_cases():
    nodes = json.loads((PROJECT / "target/manifest.json").read_text(encoding="utf-8"))["nodes"]
    cases = yaml.safe_load(Path(__file__).with_name("intermediate_cases.yml")
                           .read_text(encoding="utf-8"))["unit_tests"]
    require(len(cases) >= 4, "Missing intermediate cases")
    with connection(DBT) as cur:
        cur.execute("SET TRANSACTION READ ONLY")
        for case in cases:
            model = nodes["model.nexusai_analytics." + case["model"]]
            source, = case["given"]
            parent, = model["depends_on"]["nodes"]
            require(source["input"] == "ref('" + nodes[parent]["name"] + "')", "Fixture parent")
            relation = nodes[parent]["relation_name"]
            code = model["compiled_code"]
            require(code.count(relation) == 1, "Expected a single compiled reference")
            # The PostgreSQL view row type gives nulls and literals their actual input types.
            fixture = "(select * from json_populate_recordset(null::" + relation + ", %s))"
            expected = case["expect"]["rows"]
            fields = list(expected[0]) if expected else ["observations"]
            require(all(re.fullmatch("[a-z_]+", f) for f in fields), "Invalid fixture field")
            cur.execute("select " + ", ".join(fields) + " from (" +
                        code.replace(relation, fixture) + ") calculated", (Json(source["rows"]),))
            actual = Counter(cur.fetchall())
            target = Counter(tuple(Decimal(str(v)) if isinstance(v, float) else v
                                   for v in (row.get(f) for f in fields)) for row in expected)
            require(actual == target, f"{case['name']}: {actual} != {target}")
            print(case["name"], "passed", len(expected), "rows")


if __name__ == "__main__":
    verify_cases()
