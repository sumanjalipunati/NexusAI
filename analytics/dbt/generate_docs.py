"""Generate and validate the local dbt catalog using the restricted login."""
import json
import os
from pathlib import Path
import subprocess
import sys

from verify_baseline import PROJECT, dbt_environment


def main():
    dbt = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    result = subprocess.run(
        [str(dbt), "docs", "generate", "--profiles-dir", "."],
        cwd=PROJECT, env=dbt_environment(), capture_output=True, timeout=360,
    )
    if result.returncode:
        raise SystemExit("Catalog generation failed. Inspect local dbt logs privately.")
    target = PROJECT / "target"
    manifest = json.loads((target / "manifest.json").read_bytes())
    catalog = json.loads((target / "catalog.json").read_bytes())
    models = {k for k in manifest["nodes"] if k.startswith("model.")}
    sources = set(manifest["sources"])
    if (len(models) != 26 or not sources or not models <= catalog["nodes"].keys()
            or not sources <= catalog["sources"].keys() or catalog.get("errors")
            or not (target / "index.html").stat().st_size):
        raise SystemExit("Incomplete dbt documentation")
    print("Catalog verified", len(models), "models and", len(sources), "sources")


if __name__ == "__main__":
    main()

