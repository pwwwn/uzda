import json
import sys
from pathlib import Path

root = Path(__file__).resolve().parent.parent / "datasets"
acl = {d["principal"]: d for d in json.loads((root / "permissions.yaml").read_text())}
q = json.loads(sys.argv[1])
p = acl.get(q.get("principal"), {"clearance": "public"})
allowed = q.get("required", "public") == "public" or p.get("clearance") == "restricted"
print(json.dumps({"principal": q.get("principal"), "allowed": allowed, "clearance": p.get("clearance", "public")}, ensure_ascii=False))
