"""Plans shard moves with Meta's Rebalancer.

Reads one JSON request per line on stdin and writes one JSON response per line
on stdout, so the Go caller can keep a single process alive across passes.
"""

import json
import sys

from rebalancer import ProblemSolver


def solve(req):
    assignment = req["assignment"]
    loads = req["loads"]
    shards = [s for shards in assignment.values() for s in shards]

    solver = ProblemSolver(service_name="shard-manager", service_scope="lbreplay")
    solver.disable_scuba_logging()
    solver.disable_solution_summary()
    (
        solver.set_object_name("shard")
        .set_container_name("executor")
        .set_assignment(assignment)
        .add_object_dimension("load", {s: loads.get(s, 0.0) for s in shards})
        .add_object_dimension("moves", {s: 1.0 for s in shards})
    )
    if req.get("frozen"):
        solver.add_constraint(
            {"avoidMovingSpec": {"name": "cooldown", "objects": req["frozen"]}}
        )
    # Load above upperBound times the mean is penalised; below it is free,
    # which plays the role of greedy's upper hysteresis band.
    solver.add_goal(
        {
            "balanceSpec": {
                "name": "balance_load",
                "scope": "executor",
                "dimension": "load",
                "upperBound": req["balance_upper_bound"],
            }
        }
    )
    solver.add_goal(
        {"minimizeMovementSpec": {"name": "few_moves", "scope": "executor", "dimension": "moves"}},
        weight=req.get("move_weight", 0.01),
    )
    solver.add_solver(
        {
            "localSearchSolverSpec": {
                "solveTime": req["solve_time_sec"],
                "stopAfterMoves": req["move_budget"],
                "randomSeed": 1,
                "moveTypeList": [{"singleMoveTypeSpec": {}}, {"swapMoveTypeSpec": {}}],
            }
        }
    )
    return {"assignment": solver.solve()["assignment"]}


def main():
    for line in sys.stdin:
        try:
            resp = solve(json.loads(line))
        except Exception as e:  # report to the caller instead of dying mid-replay
            resp = {"error": repr(e)}
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
