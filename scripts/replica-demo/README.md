# Shard replica demo

`run.sh` starts etcd, a shard manager server and four canary processes for the
`replica-demo` namespace (8 shards, `shardDistributor.replicaCount: 3` in
`config/dynamicconfig/development.yaml`). It prints where every replica sits and
what `GetShardOwner` answers, kills one canary process with `SIGKILL`, and prints
both again once the leader has refilled the missing replicas.

```sh
ETCD_BIN=/path/to/etcd scripts/replica-demo/run.sh
```

Each canary process runs two executors, so the demo has eight executors.

What to look for:

- Every shard has exactly three replicas, on three different executors.
- After the kill, every shard is back to three replicas within a few seconds
  (heartbeat TTL 2s plus one rebalance).
- `GetShardOwner` only changes for shards whose owner was on the killed process.
  The owner is the replica with the highest hash of (shard ID, executor ID), and the
  canaries' spectators pick the same one.

While it runs, editing the replica count in the dynamic config file changes the
placement within a few seconds. A count above the number of executors places one
replica per executor and logs that the namespace is under-replicated.
