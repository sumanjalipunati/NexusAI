"""Validate PBIR structure, bindings and actual PostgreSQL Import queries."""
import json
from decimal import Decimal
from pathlib import Path
import re
import sys
from functools import lru_cache

from build_report import ROOT, MODEL, REPORT, semantic
sys.path.insert(0,str(ROOT.parent/"analytics/dbt"))
from wp73_access import BI, connection, require


def read(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def saved_model():
    """Compare Desktop's single-line TMDL definitions with the reviewed contract."""
    root = ROOT / MODEL / "definition"
    if not root.exists():
        return read(ROOT/MODEL/"model.bim")["model"]
    model = semantic(save=False)
    paths = {p.stem:p for p in (root/"tables").glob("*.tmdl")}
    require(set(paths) == {t["name"] for t in model["tables"]}, "Unexpected TMDL tables")
    for table in model["tables"]:
        name = table["name"]
        lines = [line.strip() for line in paths[name].read_text(encoding="utf-8-sig").splitlines()]
        expected = table["partitions"][0]["source"]["expression"][1].strip()
        require([s for s in lines if "PostgreSQL.Database(" in s] == [expected],
                f"Changed connection or SQL in {name}")
        require([s.split(": ",1)[1] for s in lines if s.startswith("sourceColumn: ")] ==
                [c["sourceColumn"] for c in table["columns"]], f"Changed columns in {name}")
        actual = {k.strip("'"):v for k,v in (s[8:].split(" = ",1)
                  for s in lines if s.startswith("measure "))}
        require(actual == {m["name"]:m["expression"] for m in table["measures"]},
                f"Changed DAX in {name}")
    links = (root/"relationships.tmdl").read_text(encoding="utf-8-sig")
    actual_links = {tuple(s.strip() for s in part.splitlines()[1:] if s.strip())
                    for part in links.split("relationship ") if part.strip()}
    require(links.count("relationship ") == 6 and actual_links ==
            {(f"fromColumn: {r['fromTable']}.EditionId", "toColumn: Release.EditionId")
             for r in model["relationships"]}, "Changed TMDL relationships")
    print("Desktop TMDL checked",len(paths),"tables",len(actual_links),"relationships")
    return model


def validate_schemas(files):
    from jsonschema import validators
    from referencing import Registry, Resource
    import requests

    @lru_cache(None)
    def get(uri):
        require(uri.startswith("https://developer.microsoft.com/json-schemas/"),"Unexpected schema URL")
        response = requests.get(uri, timeout=30)
        response.raise_for_status()
        return Resource.from_contents(response.json())
    registry = Registry(retrieve=get)
    for path in files:
        doc = read(path)
        if "$schema" not in doc:
            continue
        uri = doc["$schema"]
        resource = get(uri)
        validator = validators.validator_for(resource.contents)
        for error in validator(resource.contents,registry=registry.with_resource(uri, resource)).iter_errors(doc):
            raise ValueError(f"{path.name} {error.json_path}: {error.message[:220]}")
    print("Microsoft schema documents validated:", get.cache_info().currsize)


def main():
    report = ROOT/REPORT
    files = list(report.rglob("*.json")) + [report/"definition.pbir",ROOT/MODEL/"definition.pbism"]
    files = [p for p in files if ".pbi" not in p.parts]
    if "--schemas" in sys.argv:
        validate_schemas(files)
    model = saved_model()
    bindings = set()
    data = {}
    queries = {}
    with connection(BI) as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        for table in model["tables"]:
            name = table["name"]
            for tag in ["columns","measures"]:
                bindings.update((name,x["name"]) for x in table[tag])
            expr = table["partitions"][0]["source"]["expression"][1]
            query = re.search(r'Query="(.*)"\]',expr).group(1).replace('""','"')
            require("bi.published_gold" in query,"Invalid source")
            queries[name] = query
            cur.execute(query)
            names = [c.name for c in cur.description]
            require(names == [c["sourceColumn"] for c in table["columns"]], "Field mismatch")
            data[name] = [dict(zip(names,row)) for row in cur.fetchall()]
        # Recompute the cards from disjoint groups and raw message outcomes.
        cur.execute(f'''with products as ({queries["Products"]}),
                            equipment as ({queries["Equipment"]}),
                            quality as ({queries["Quality"]})
            select (select round(100 * sum("F") / nullif(sum("N"),0),2) from products),
                   (select round(100 * sum("F") / nullif(sum("N"),0),2) from equipment),
                   round(100.0 * ("Invalid"+"Conflict") / nullif("Total",0),2)
            from quality''')
        rates, = cur.fetchall()
        print("SQL percentages (batch, simulated, rejected)", rates)
    release, = data["Release"]
    require(len(model["relationships"]) == 6 and
            {r["fromTable"] for r in model["relationships"]} == set(data) - {"Release"},
            "Each summary needs one release relationship")
    for rel in model["relationships"]:
        require(rel["fromCardinality"] == "many" and rel["toCardinality"] == "one"
                and rel["crossFilteringBehavior"] == "oneDirection"
                and rel["fromColumn"] == rel["toColumn"] == "EditionId", "Unsafe relationship")
        require(rel["toTable"]=="Release" and all(row["EditionId"]==release["EditionId"]
            for row in data[rel["fromTable"]]),"Mixed releases")
    batch, = data["Batch"]
    sim, = data["Simulation"]
    quality, = data["Quality"]
    for fact,group in ((batch,"Products"),(sim,"Equipment")):
        for field in ("N","F"):
            require(fact[field]==sum(row[field] for row in data[group]), "Total mismatch")
    require(sim["N"]==quality["Accepted"] and quality["Total"]==quality["Accepted"]+
            quality["Duplicate"]+quality["Rejected"] and quality["Rejected"]==quality["Conflict"]+
            quality["Invalid"], "Quality mismatch")
    require(all(row["N"]==batch["N"] for row in data["Categories"]), "Category denominator")
    if release["EditionId"] == 1 and release["BatchRun"] == "f0b936b5-0d14-4cba-a463-3b95009b48ac":
        require((batch["N"], batch["F"], sum(r["Hits"] for r in data["Categories"])) ==
                (11000, 362, 397), "Reference batch changed")
        require(rates[0] == Decimal("3.29"), "Batch failure percentage")
    if release["StreamRun"] == "4b8c0adf-9e26-49b3-b730-86d9905f27c8":
        require((sim["N"], sim["F"], len(data["Equipment"]), quality["Total"],
                 quality["Invalid"], quality["Conflict"], quality["Duplicate"]) ==
                (33, 0, 10, 43, 6, 1, 3), "Reference simulation changed")
        require(rates[1] == 0 and rates[2] == Decimal("16.28"),
                "Simulation rejection percentage")
    pages = list(report.rglob("page.json"))
    require(len(pages)==5,"Missing report pages")
    count = 0
    for page in pages:
        tags = []
        for f in page.parent.rglob("visual.json"):
            v = read(f)["visual"]
            if v["visualType"]=="textbox":
                tags.append(str(v))
                continue
            for role in v["query"]["queryState"].values():
                for p in role["projections"]:
                    prop, = p["field"].values()
                    require((prop["Expression"]["SourceRef"]["Entity"],prop["Property"]) in bindings,
                            "Unknown visual field")
            count += 1
        require("SYNTHETIC DATA" in str(tags),"Missing population label")
    print("Pages",len(pages),"data visuals",count,"edition",release["EditionId"])
    print("SQL rows", {k:len(v) for k,v in data.items()})
    print("Batch",batch,"simulation",sim,"quality",quality,
          "occurrences",sum(r["Hits"] for r in data["Categories"]))


if __name__=="__main__":
    main()
