"""CLI for A2A Multi-Hop Delegation DAG."""
import argparse
import json
from typing import List, Optional
from .core import DelegationDagTracker, DelegationPolicy


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Validate A2A multi-hop delegation trees, budgets, and cycles")
    parser.add_argument("--plan", help="Path to JSON delegation plan with root and edges")
    parser.add_argument("--max-depth", type=int, default=4, help="Maximum delegation hop depth")
    parser.add_argument("--max-fanout", type=int, default=4, help="Maximum children per node")
    args = parser.parse_args(argv)

    tracker = DelegationDagTracker(
        DelegationPolicy(max_depth=args.max_depth, max_fanout=args.max_fanout, hop_overhead_ms=100)
    )
    if args.plan:
        with open(args.plan, "r", encoding="utf-8") as fh:
            plan = json.load(fh)
        r = plan["root"]
        root_id = r["taskId"]
        tracker.create_root(root_id, r["agentId"], r["capability"], int(r["deadlineMs"]))
        for edge in plan.get("edges", []):
            tracker.delegate(
                edge["parentTaskId"],
                edge["taskId"],
                edge["toAgent"],
                edge["capability"],
                edge.get("budgetMs"),
            )
    else:
        root_id = "task-root"
        tracker.create_root(root_id, "planner-agent", "orchestrate", 4000)
        tracker.delegate(root_id, "task-search", "search-agent", "web_search", 2500)
        tracker.delegate(root_id, "task-pricing", "commerce-agent", "quote_sku", 2000)
        tracker.delegate("task-search", "task-verify", "fact-agent", "verify_source", 1200)
        tracker.consume_budget("task-verify", 350)

    summary = tracker.subtree_summary(root_id)
    print(
        json.dumps(
            {
                "rootTaskId": summary.root_task_id,
                "nodeCount": summary.node_count,
                "maxDepth": summary.max_depth,
                "agentsInvolved": list(summary.agents_involved),
                "criticalPath": list(tracker.critical_path(root_id)),
                "adjacency": tracker.export_adjacency(root_id),
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
