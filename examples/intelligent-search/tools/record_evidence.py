import json
import sys

q = json.loads(sys.argv[1])
required = {"claim", "citations"}
missing = sorted(required - q.keys())
print(json.dumps({"accepted": not missing and bool(q.get("citations")), "missing": missing, "citation_count": len(q.get("citations", []))}, ensure_ascii=False))
