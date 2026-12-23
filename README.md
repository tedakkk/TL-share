```
python3 - "$ATLAS_URL" <<'EOF'
import sys, requests
from requests_kerberos import HTTPKerberosAuth, OPTIONAL

base = sys.argv[1].rstrip("/")
s = requests.Session()
s.auth = HTTPKerberosAuth(mutual_authentication=OPTIONAL)

for t in ["hive_db", "hive_table", "hive_process", "spark_process"]:
    r = s.get(f"{base}/api/atlas/v2/search/basic", params={"typeName": t, "excludeDeletedEntities": "true", "limit": 5})
    d = r.json() if r.ok else {"error": r.status_code}
    print(t, "-> status:", r.status_code, "approx:", d.get("approximateCount"), "returned:", len(d.get("entities", [])))

tbls = s.get(f"{base}/api/atlas/v2/search/basic", params={"typeName": "hive_table", "excludeDeletedEntities": "true", "limit": 3}).json()
for e in tbls.get("entities", []):
    guid = e["guid"]
    detail = s.get(f"{base}/api/atlas/v2/entity/guid/{guid}").json()
    ent = detail.get("entity", {})
    rel = ent.get("relationshipAttributes", {})
    attrs = ent.get("attributes", {})
    ref = detail.get("referredEntities", {})
    cols = rel.get("columns") or attrs.get("columns") or []
    pkeys = rel.get("partitionKeys") or attrs.get("partitionKeys") or []
    sample_cols = [
        (ref.get(c.get("guid"), {}).get("attributes", {}).get("name"),
         ref.get(c.get("guid"), {}).get("attributes", {}).get("type"),
         ref.get(c.get("guid"), {}).get("attributes", {}).get("comment"))
        for c in cols[:3]
    ]
    lin = s.get(f"{base}/api/atlas/v2/lineage/{guid}", params={"direction": "BOTH", "depth": 1}).json()
    print("TABLE:", attrs.get("qualifiedName"), "| cols:", len(cols), "pkeys:", len(pkeys),
          "| lineage_edges:", len(lin.get("relations", [])), "| sample_cols:", sample_cols)
EOF
```
