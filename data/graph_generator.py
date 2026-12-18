import json, random
random.seed(42)

TENANTS = ["T1", "T2", "T3", "T4"]
ROLE_NAMES = ["viewer", "editor", "analyst", "billing", "admin"]
RES_NAMES  = ["dashboard", "orders_api", "invoices_db", "reports_s3", "users_table", "audit_logs"]

vertices, edges = [], []

for t in TENANTS:
    users = [f"{t}_U{i:02d}" for i in range(1, 9)]
    roles = [f"{t}_R{i:02d}" for i in range(1, 6)]
    res   = [f"{t}_RES{i:02d}" for i in range(1, 7)]

    for u in users: vertices.append({"id": u, "tenant_id": t, "type": "user", "name": u})
    for r, rn in zip(roles, ROLE_NAMES): vertices.append({"id": r, "tenant_id": t, "type": "role", "name": rn})
    for rs, rsn in zip(res, RES_NAMES): vertices.append({"id": rs, "tenant_id": t, "type": "resource", "name": rsn})

    for u in users:
        for r in random.sample(roles[:4], k=random.choice([1, 2])):
            edges.append({"src": u, "dst": r, "relation": "HAS_ROLE", "tenant_id": t, "authorized": True})
    for i, r in enumerate(roles):
        targets = res if i == 4 else random.sample(res, k=random.randint(2, 3))
        for rs in targets:
            edges.append({"src": r, "dst": rs, "relation": "CAN_ACCESS", "tenant_id": t, "authorized": True})
    for u in users:
        for rs in random.sample(res, k=random.randint(1, 2)):
            edges.append({"src": u, "dst": rs, "relation": "ACCESSED", "tenant_id": t, "authorized": True})

# Injected anomalies:
# 1) Over-privileged user: T1_U01 has all 5 roles (threshold >= 4)
existing = {(e["src"], e["dst"], e["relation"]) for e in edges}
for i in range(1, 6):
    if ("T1_U01", f"T1_R{i:02d}", "HAS_ROLE") not in existing:
        edges.append({"src": "T1_U01", "dst": f"T1_R{i:02d}", "relation": "HAS_ROLE", "tenant_id": "T1", "authorized": True})

# 2) Hot resource: T2_RES01 accessed by all 8 users + all 5 roles -> inDegree = 13 (threshold >= 11)
for u in [f"T2_U{i:02d}" for i in range(1, 9)]:
    if (u, "T2_RES01", "ACCESSED") not in existing:
        edges.append({"src": u, "dst": "T2_RES01", "relation": "ACCESSED", "tenant_id": "T2", "authorized": True})
for r in [f"T2_R{i:02d}" for i in range(1, 6)]:
    if (r, "T2_RES01", "CAN_ACCESS") not in existing:
        edges.append({"src": r, "dst": "T2_RES01", "relation": "CAN_ACCESS", "tenant_id": "T2", "authorized": True})

# 3) Cross-tenant links: 1 unauthorized breach (T1->T2) + 1 authorized share (T3->T4)
edges.append({"src": "T1_U03", "dst": "T2_RES02", "relation": "ACCESSED", "tenant_id": "T1", "authorized": False})
edges.append({"src": "T3_U01", "dst": "T4_RES01", "relation": "ACCESSED", "tenant_id": "T3", "authorized": True})

with open("data/graph_vertices.jsonl", "w") as f:
    for v in vertices: f.write(json.dumps(v) + "\n")
with open("data/graph_edges.jsonl", "w") as f:
    for e in edges: f.write(json.dumps(e) + "\n")

print(f"Generated {len(vertices)} vertices & {len(edges)} edges across {len(TENANTS)} tenants.")
