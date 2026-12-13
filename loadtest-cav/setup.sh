#!/bin/bash
# Usage: bash setup.sh REPO_DIR  -> creates /home/user/wt-{master,pr256,cav} with the load harness, and installs etcd 3.6.5
set -e
KIT=$(cd "$(dirname "$0")" && pwd)
REPO=${1:-/home/user/shard-manager}
cd "$REPO"
git fetch -q origin master bounded-on-distribution compare-assignment-version testcluster-random-schedule
declare -A REF=([master]=origin/master [pr256]=origin/bounded-on-distribution [cav]=origin/compare-assignment-version)
for name in master pr256 cav; do
  WT=/home/user/wt-$name
  if [ ! -d $WT ]; then
    git worktree add -q $WT ${REF[$name]} -B lt-$name
    cd $WT
    if ! git -c user.name=t -c user.email=t@t merge -q --no-edit origin/testcluster-random-schedule >/dev/null 2>&1; then
      for f in $(git diff --name-only --diff-filter=U); do git checkout --theirs "$f"; done
      git add -A && git -c user.name=t -c user.email=t@t commit -qm "merge testcluster-random-schedule"
    fi
    for f in $KIT/*_test.go.txt; do b=$(basename $f .txt); cp $f service/sharddistributor/testcluster/$b; done
    cd "$REPO"
  fi
  echo "$name: $(git -C $WT log -1 --format=%h ${REF[$name]})"
done
if ! command -v etcd >/dev/null; then
  mkdir -p /tmp/etcd-dl && cd /tmp/etcd-dl
  curl -sSL -o etcd.tgz https://github.com/etcd-io/etcd/releases/download/v3.6.5/etcd-v3.6.5-linux-amd64.tar.gz
  tar xzf etcd.tgz && cp etcd-v3.6.5-linux-amd64/etcd etcd-v3.6.5-linux-amd64/etcdctl /usr/local/bin/
fi
for name in master pr256 cav; do (cd /home/user/wt-$name && go vet ./service/sharddistributor/testcluster/ && echo "$name builds"); done
