"""Generate the local PBIP, TMSL and enhanced PBIR files. No credentials."""
import json
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

ROOT = Path(__file__).resolve().parent
SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item/"
REPORT = "NexusAI.Report/"
MODEL = "NexusAI.SemanticModel/"
EDITION = 1
INT = "int64"
DEC = "double"
TXT = "string"
COUNT = "#,0"
PCT = "0.00%"
NUM = "0.00"
tables, links = [], []
measures = {}
columns = {}
queries = {}


def write(name, data):
    path = ROOT / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2)+"\n", encoding="utf-8")


def schema(path):
    return SCHEMA + path + "/schema.json"


def model_table(name, query, fields):
    queries[name] = query
    columns[name] = dict(fields)
    table = {"name": name, "columns": [
        {"name": col, "dataType": typ, "sourceColumn": col, "summarizeBy": "none",
         "isHidden": col == "EditionId"} for col, typ in fields],
        "partitions": [{"name": name, "mode": "import", "source": {"type": "m",
        "expression": ['let', '    DB = PostgreSQL.Database("127.0.0.1:5432", "nexusai", [Query="' +
                       query.replace('"','""') + '"])', 'in', '    DB']}}], "measures": []}
    tables.append(table)
    if name != "Release":
        links.append(dict(name=str(uuid5(NAMESPACE_URL,"nexusai/"+name)), fromTable=name,
                          fromColumn="EditionId", toTable="Release", toColumn="EditionId",
                          fromCardinality="many", toCardinality="one", crossFilteringBehavior="oneDirection"))


def metric(table, name, dax, fmt=COUNT):
    obj = {"name": name, "expression": dax}
    if fmt:
        obj["formatString"] = fmt
    next(t for t in tables if t["name"] == table)["measures"].append(obj)
    measures[name] = table


def source(name, kind, output, text="", nums="", real=""):
    fields = [("EditionId",INT)]
    sql = ['g.edition as "EditionId"']
    for spec,typ,cast in [(text,TXT,"text"),(nums,INT,"bigint"),(real,DEC,"double precision")]:
        for pair in spec.split():
            alias, key = pair.split(":")
            fields.append((alias,typ))
            sql.append(f"""(item->>'{key}')::{cast} as "{alias}" """)
    model_table(name, "select "+", ".join(sql) +
        f" from bi.published_gold g cross join lateral jsonb_array_elements(g.payload->'data'->'{output}') item"
        f" where g.edition={EDITION} and g.kind='{kind}' and g.is_synthetic", fields)


def semantic(save=True):
    tables.clear()
    links.clear()
    measures.clear()
    columns.clear()
    queries.clear()
    model_table("Release", f"""select b.edition as "EditionId", b.run_id::text as "BatchRun", s.run_id::text as "StreamRun", b.source_version as "SilverVersion", s.source_version as "OutcomeVersion", b.published_at::text as "Published", b.source_id::text as "BatchSource", s.source_id::text as "StreamSource", b.payload->>'outputs' as "BatchVersions", s.payload->>'outputs' as "StreamVersions" from bi.published_gold b join bi.published_gold s using(edition) where b.kind='batch' and s.kind='simulation' and b.edition={EDITION} and b.is_synthetic and s.is_synthetic""",
        [("EditionId",INT),("BatchRun",TXT),("StreamRun",TXT),("SilverVersion",INT),
         ("OutcomeVersion",INT),("Published",TXT),("BatchSource",TXT),("StreamSource",TXT),
         ("BatchVersions",TXT),("StreamVersions",TXT)])
    source("Batch","batch","equipment_kpis",nums="N:total_observations F:total_failures",
           real="Power:avg_power_kw Air:avg_air_temperature_c Process:avg_process_temperature_c Torque:avg_torque_nm")
    source("Products","batch","product_type_summary","Class:product_type",
           "N:total_observations F:total_failures","Power:avg_power_kw Torque:avg_torque_nm Air:avg_air_temperature_c")
    source("Categories","batch","failure_category_summary","Code:failure_category",
           "N:total_observations Hits:failure_count")
    source("Simulation","simulation","streaming_equipment_kpis",nums="N:total_observations F:failure_observations Machines:equipment_count",real="Power:avg_mechanical_power_kw")
    source("Equipment","simulation","streaming_equipment_summary","Machine:equipment_id",
           "N:total_observations F:failure_observations","Power:avg_mechanical_power_kw Torque:avg_torque_nm Peak:max_mechanical_power_kw")
    source("Quality","simulation","streaming_quality_summary",nums="Total:total_messages Accepted:accepted_messages Invalid:invalid_messages Conflict:conflicting_messages Duplicate:duplicate_messages Rejected:rejected_messages")
    for t,p in [("Batch","Batch"),("Products","Product"),("Simulation","Simulated"),("Equipment","Machine")]:
        metric(t,p+" observations",f"SUM('{t}'[N])")
        metric(t,p+" failures",f"SUM('{t}'[F])")
        metric(t,p+" failure rate",f"DIVIDE([{p} failures], [{p} observations])",PCT)
        metric(t,p+" power kW",f"SELECTEDVALUE('{t}'[Power])","0.0000" if t in ("Equipment","Simulation") else NUM)
    for col in ["Air","Process","Torque"]:
        metric("Batch",col+(" Nm" if col=="Torque" else " °C"),f"MAX('Batch'[{col}])",NUM)
    metric("Simulation","Equipment count","MAX('Simulation'[Machines])")
    metric("Equipment","Peak kW","MAX('Equipment'[Peak])","0.0000")
    metric("Categories","Occurrences","SUM('Categories'[Hits])")
    metric("Categories","Category rate","IF(HASONEVALUE('Categories'[Code]), DIVIDE([Occurrences], MAX('Categories'[N])))",PCT)
    for c in ["Total","Accepted","Invalid","Conflict","Duplicate","Rejected"]:
        metric("Quality",c+" messages",f"SUM('Quality'[{c}])")
    for c in ["Accepted","Rejected","Duplicate"]:
        metric("Quality",c+" share",f"DIVIDE([{c} messages], [Total messages])",PCT)
    metric("Release","Edition number","MAX('Release'[EditionId])")
    if not save:
        return {"tables":tables,"relationships":links}
    write(MODEL+"definition.pbism", {"$schema":schema("semanticModel/definitionProperties/1.0.0"),"version":"1.0","settings":{}})
    write(MODEL+"model.bim", {"name":"NexusAI","compatibilityLevel":1600,
          "model":{"culture":"en-US","sourceQueryCulture":"en-US","defaultPowerBIDataSourceVersion":"powerBI_V3",
                   "tables":tables,"relationships":links}})


def literal(value):
    return {"expr":{"Literal":{"Value":value}}}


def color(code):
    return {"solid":{"color":literal("'#"+code+"'")}}


def props(**kwargs):
    return [{"properties":kwargs}]


def label(title, size, ink):
    return {"visualType":"textbox","objects":{"general":props(paragraphs=[
        {"textRuns":[{"value":title,"textStyle":{"fontSize":str(size)+"pt",
         "fontFamily":"Segoe UI Semibold","color":"#"+ink}}]}])}}


def query_field(f):
    if "." in f:
        t,prop = f.split(".")
        assert prop in columns[t]
        tag = "Column"
    else:
        t,prop,tag = measures[f],f,"Measure"
    return {"field":{tag:{"Expression":{"SourceRef":{"Entity":t}},"Property":prop}},
            "queryRef":t+"."+prop,"nativeQueryRef":prop}


def plot(kind, title, fields):
    bindings = {"card":["Values"],"tableEx":["Values"],"clusteredBarChart":["Category","Y"],
                "clusteredColumnChart":["Category","Y"]}[kind]
    groups = [fields] if len(bindings)==1 else [[fields[0]],fields[1:]]
    return {"visualType":kind,"query":{"queryState":{
        role:{"projections":[query_field(f) for f in group]} for role,group in zip(bindings,groups)}},
        "visualContainerObjects":{
            "title":props(show=literal("true"),text=literal("'"+title+"'"),
                          fontColor=color("143552"),fontSize=literal("13D")),
            "background":props(show=literal("true"),color=color("FFFFFF"),transparency=literal("0D")),
            "border":props(show=literal("true"),color=color("D5E1EA"),radius=literal("8D"))}}


PAGES = [
 ("Executive overview","DELTA BATCH   /   Published operating profile",
  ["Batch observations","Batch failures","Batch failure rate","Batch power kW"],
  [("clusteredColumnChart","Failure rate by product class",["Products.Class","Product failure rate"]),
   ("clusteredBarChart","Category occurrences · labels can overlap",["Categories.Code","Occurrences"])],
  ("Batch operating conditions",["Air °C","Process °C","Torque Nm","Batch power kW"])),
 ("Product performance","DELTA BATCH   /   Compare product classes",
  ["Product observations","Product failures","Product failure rate","Edition number"],
  [("clusteredBarChart","Observation volume",["Products.Class","Product observations"]),
   ("clusteredColumnChart","Failed observations",["Products.Class","Product failures"])],
  ("Product mix · rates use class denominators",["Products.Class","Product observations","Product failures","Product failure rate","Product power kW"])),
 ("Failure patterns","DELTA BATCH   /   Overlapping categories are counted separately",
  ["Occurrences","Batch observations","Batch failures","Batch failure rate"],
  [("clusteredBarChart","Occurrences by failure code",["Categories.Code","Occurrences"]),
   ("clusteredBarChart","Share of all observations",["Categories.Code","Category rate"])],
  ("TWF Tool wear  /  HDF Heat dissipation  /  PWF Power  /  OSF Overstrain  /  RNF Random",["Categories.Code","Occurrences","Category rate"])),
 ("Quality and lineage","SIMULATION   /   Message outcomes and publication evidence",
  ["Total messages","Accepted messages","Rejected messages","Rejected share"],
  [("tableEx","Quality · duplicates excluded from rejection",["Accepted share","Duplicate share","Rejected share"]),
   ("tableEx","Rejected = invalid + conflict",["Invalid messages","Conflict messages","Duplicate messages"])],
  ("Publication IDs and verification lineage",["Release.BatchRun","Release.StreamRun","Release.SilverVersion","Release.OutcomeVersion","Release.Published"])),
 ("Equipment simulation","SIMULATION   /   Accepted events from one Gold snapshot",
  ["Simulated observations","Equipment count","Simulated failures","Simulated power kW"],
  [("clusteredBarChart","Events per simulated machine",["Equipment.Machine","Machine observations"]),
   ("clusteredBarChart","Peak mechanical power · kW",["Equipment.Machine","Peak kW"])],
  ("Machine summary · snapshot only",["Equipment.Machine","Machine observations","Machine failures","Machine failure rate","Machine power kW","Peak kW"]))
]


def report():
    write("NexusAI.pbip",{"version":"1.0","artifacts":[{"report":{"path":"NexusAI.Report"}}],
                          "settings":{"enableAutoRecovery":True}})
    write(REPORT+"definition.pbir",{"$schema":schema("report/definitionProperties/2.0.0"),
        "version":"4.0","datasetReference":{"byPath":{"path":"../NexusAI.SemanticModel"}}})
    root=REPORT+"definition/"
    base="report/definition/"
    write(root+"version.json",{"$schema":schema(base+"versionMetadata/1.0.0"),"version":"2.0.0"})
    write(root+"report.json",{"$schema":schema(base+"report/2.1.0"),"themeCollection":{}})
    order=[]
    for page,(title,subtitle,cards,charts,detail) in enumerate(PAGES,1):
        key=f"{page:020x}"
        order.append(key)
        folder=root+"pages/"+key+"/"
        write(folder+"page.json",{"$schema":schema(base+"page/2.0.0"),"name":key,
            "displayName":f"{page:02}  {title}","displayOption":"FitToPage","width":1440,"height":920,
            "objects":{"background":props(color=color("F2F6F9"),transparency=literal("0D"))}})
        items=[(24,12,920,56,label(title,27,"123653")),
               (24,68,990,38,label(subtitle,13,"306483")),
               (1010,21,405,52,label(f"SYNTHETIC DATA   /   EDITION {EDITION}",15,"007768"))]
        for j,c in enumerate(cards):
            items.append((24+350*j,114,338,132,plot("card",c,[c])))
        for j,(kind,heading,fields) in enumerate(charts):
            items.append((24+700*j,262,688,360 if page!=4 else 200,plot(kind,heading,fields)))
        items.append((24,638 if page!=4 else 480,1388,246 if page!=4 else 404,plot("tableEx",*detail)))
        for index,(x,y,w,h,visual) in enumerate(items,1):
            ident=f"{page:010x}{index:010x}"
            write(folder+"visuals/"+ident+"/visual.json",{
                "$schema":schema(base+"visualContainer/2.1.0"),"name":ident,
                "position":dict(x=x,y=y,z=index,width=w,height=h,tabOrder=index),"visual":visual})
    write(root+"pages/pages.json",{"$schema":schema(base+"pagesMetadata/1.0.0"),
                                 "pageOrder":order,"activePageName":order[0]})


if __name__ == "__main__":
    if (ROOT / MODEL / "definition").exists():
        raise SystemExit("Desktop TMDL project present. Generate in a separate empty directory.")
    semantic()
    report()
