import json
import sys
from pathlib import Path

root = Path(__file__).resolve().parent.parent / "datasets"
docs = {d["id"]: d for d in json.loads((root / "documents.yaml").read_text())}
q = json.loads(sys.argv[1])
acl = {row["principal"]: row["clearance"] for row in json.loads((root / "permissions.yaml").read_text())}
allowed = acl.get(q.get("principal"), "public")
d = docs.get(q.get("id"))
if not d:
    print(json.dumps({"error": "not_found"}))
    raise SystemExit
if d.get("access") == "restricted" and allowed != "restricted":
    print(json.dumps({"error": "access_denied", "id": d["id"]}))
    raise SystemExit
print(json.dumps(d, ensure_ascii=False))
