# Load kit for compare-assignment-version (scratch, not for merge)

1. `bash loadtest-cav/setup.sh "$(pwd)"` from the repo root. Creates /home/user/wt-master (origin/master),
   /home/user/wt-pr256 (origin/bounded-on-distribution, the PR 256 line with the per-round repair) and
   /home/user/wt-cav (origin/compare-assignment-version), each merged with origin/testcluster-random-schedule
   and with the harness copied into service/sharddistributor/testcluster. Installs etcd 3.6.5.
2. `bash loadtest-cav/run.sh TARGET NAME OUTDIR ENV=VAL...` runs one scenario with a fresh etcd on :2379 and
   prints the summary lines. Only one run at a time per machine (it kills etcd).

Knobs: SHARDS EXECS SERVERS SPECS HB STORM FRACTION_PCT STORM_TIMEOUT CONVERGE WINDOW COMPRESSION ROLL_GAP
STATIC_MD=1 (every executor reports fixed metadata; its first heartbeat moves the assignment version)
MD_CHURN_PCT / MD_CHURN_EVERY (that % of executors change a metadata value every interval: each heartbeat moves the version)
CHURN_FROM_START=1 (churn already during cold start) CHURN_WARMUP DRAIN_CHURN_EVERY (drain/undrain one shard repeatedly)
STOP_LEADER_AFTER (stop the leader server that long after the storm starts; use SERVERS>=2)
STORM: kill graceful scaleup kill+scaleup drainhosts drainshards leader reset rolling metadata none
TEST='TestLoadSteady$' for steady-state windows.

Summary lines: COLDSTART / STORM (convergence, err, balance), INVARIANT (double ownership at every recorded
revision), PLANNED (rebalances and steps per rebalance), ERRKIND (why rebalances failed:
assignment-revision-conflict, guard-failed, deadline, too-many-ops ...), and the AssignShards row
(calls ops reqB respB maxReqB maxOps err fail watchEv watchB nfail; nfail = nested revision compare failed).
