import json, sys, collections
d = json.load(sys.stdin)
reps = collections.defaultdict(list)
print("executor (port/id)   status  n  shards")
for e in sorted(d["Executors"], key=lambda e: e["Metadata"].get("grpc_address","")):
    port = e["Metadata"].get("grpc_address","?").rsplit(":",1)[-1] + "/" + e["ExecutorID"].split("@")[-1][:4]
    shards = sorted((s["ShardKey"] for s in e.get("AssignedShards") or []), key=int)
    for s in shards: reps[s].append(port)
    print(f"  {port} {e['Status'][len('ExecutorStatus'):]:<8} {len(shards):>2}  {' '.join(shards)}")
print("shard -> replicas")
for s in sorted(reps, key=int):
    print(f"  {s:>2}: {' '.join(sorted(reps[s]))}  ({len(reps[s])})")
