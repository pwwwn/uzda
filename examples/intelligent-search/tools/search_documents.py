import json
import sys
from pathlib import Path

root = Path(__file__).resolve().parent.parent / "datasets"
docs = json.loads((root / "documents.yaml").read_text())
q = json.loads(sys.argv[1])
acl = {row["principal"]: row["clearance"] for row in json.loads((root / "permissions.yaml").read_text())}
allowed = acl.get(q.get("principal"), "public")
terms = q.get("query", "").casefold().split()
ranked = []
for d in docs:
    if d.get("access", "public") == "restricted" and allowed != "restricted":
        continue
    hay = " ".join([d.get("title", ""), d.get("body", ""), " ".join(d.get("aliases", []))]).casefold()
    score = sum(hay.count(term) for term in terms)
    if score:
        ranked.append((score, d["updated"], d))
ranked.sort(key=lambda x: (-x[0], x[1], x[2]["id"]))
print(json.dumps({"results": [d for _, _, d in ranked[:min(4, max(1, q.get("limit", 4)))]]}, ensure_ascii=False))
