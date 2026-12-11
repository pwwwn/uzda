import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent / "datasets"
docs = json.loads((ROOT / "documents.yaml").read_text())
q = json.loads(sys.argv[1])
acl = {row["principal"]: row["clearance"] for row in json.loads((ROOT / "permissions.yaml").read_text())}
allowed = acl.get(q.get("principal"), "public")
terms = q.get("query", "").casefold().split()
key = q.get("document")
rows = [d for d in docs if (d.get("series") == key or d.get("id") == key)
        and (d.get("access") != "restricted" or allowed == "restricted")]
rows.sort(key=lambda d: (d.get("effective", ""), d["id"]))
print(json.dumps({"series": key, "versions": rows}, ensure_ascii=False))
