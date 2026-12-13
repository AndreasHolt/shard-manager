#!/bin/bash
# Usage: bash run.sh TARGET NAME OUTDIR [ENV=VAL ...]
# Runs one load scenario against /home/user/wt-TARGET with a fresh etcd. TEST defaults to TestLoadStorm$.
T=$1; NAME=$2; OUT=$3; shift 3
mkdir -p $OUT
pkill -x etcd 2>/dev/null; sleep 1
rm -rf /tmp/etcd-run && mkdir -p /tmp/etcd-run
nohup etcd --data-dir /tmp/etcd-run/d --quota-backend-bytes 8589934592 > /tmp/etcd-run/etcd.log 2>&1 &
for i in $(seq 1 50); do etcdctl endpoint health >/dev/null 2>&1 && break; sleep 0.2; done
cd /home/user/wt-$T
TEST=${TEST:-'TestLoadStorm$'}
start=$(date +%s)
env LOADTEST=1 ETCD=1 "$@" go test ./service/sharddistributor/testcluster -run "$TEST" -v -count=1 -timeout 30m > $OUT/$NAME.log 2>&1
rc=$?
echo "ARGS $T $* rc=$rc wall=$(( $(date +%s)-start ))s" >> $OUT/$NAME.log
pkill -x etcd; sleep 1
grep -E "^(COLDSTART|STORM|INVARIANT|CHURN)|^    (PLANNED|ERRKIND)|^--- " $OUT/$NAME.log | sed "s/^/[$T $NAME] /"
