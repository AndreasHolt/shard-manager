# lbreplay

Replays a shard load CSV through a load-balancing strategy, with no executors,
store or leader election. Each CSV row is one heartbeat round: loads are fed
through greedy's real statistics code (`greedy.PrepareShardStatistics`), then
one rebalance pass runs and its moves are applied.

The CSV has no header. The first column is a timestamp (`2006-01-02 15:04:05`),
and every further column is the load of one shard.

## Strategies

- `greedy` calls `greedy.PlanRebalance` directly.
- `rebalancer` sends the same state, as one JSON line per pass, to a
  long-running Python process that solves it with
  [Rebalancer](https://github.com/facebook/rebalancer) and returns the target
  assignment. Moves are the difference from the current assignment. Shards in
  cooldown are frozen with `AvoidMovingSpec`, and the move budget is the
  solver's `stopAfterMoves`.

## Usage

```sh
python3.13 -m venv /tmp/rbvenv
/tmp/rbvenv/bin/pip install -r cmd/tools/lbreplay/solver/requirements.txt

go run ./cmd/tools/lbreplay -csv loads.csv -executors 5 -strategy greedy
go run ./cmd/tools/lbreplay -csv loads.csv -executors 5 -strategy rebalancer \
  -python /tmp/rbvenv/bin/python -out ticks.csv 2>/dev/null
```

Rebalancer wheels exist for Linux x86-64 and macOS ARM, Python 3.12 or later.

## Output

- `max/mean`: hottest executor's reported load over the mean, per tick.
- `smoothed`: the same ratio over smoothed loads, which is what both strategies balance on.
- `above floor`: `max/mean` minus the best any placement could reach that tick,
  which is the hottest single shard or the mean, whichever is larger.
- `moves`: shard moves applied over the replay.
