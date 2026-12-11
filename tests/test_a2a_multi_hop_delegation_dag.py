import contextlib
import io
import json
import os
import tempfile
import unittest
from a2a_multi_hop_delegation_dag import (
    DeadlineBudgetError,
    DelegationCycleError,
    DelegationDagTracker,
    DelegationLimitError,
    DelegationPolicy,
)
from a2a_multi_hop_delegation_dag.cli import main


class TestA2aMultiHopDelegationDag(unittest.TestCase):
    def test_tracks_multi_hop_tree_and_critical_path(self):
        t = DelegationDagTracker(DelegationPolicy(max_depth=4, max_fanout=3, hop_overhead_ms=100))
        t.create_root("r", "agent-a", "plan", 5000)
        t.delegate("r", "c1", "agent-b", "search", 3000)
        t.delegate("r", "c2", "agent-c", "calc", 1000)
        t.delegate("c1", "g1", "agent-d", "verify", 2000)
        self.assertEqual(t.critical_path("r"), ("r", "c1", "g1"))
        s = t.subtree_summary("r")
        self.assertEqual(s.node_count, 4)
        self.assertEqual(s.max_depth, 2)

    def test_detects_circular_agent_delegation_cycle(self):
        t = DelegationDagTracker(DelegationPolicy(allow_agent_reentry=False))
        t.create_root("r", "agent-a", "plan", 5000)
        t.delegate("r", "c1", "agent-b", "sub", 3000)
        t.delegate("c1", "c2", "agent-c", "sub", 2000)
        with self.assertRaises(DelegationCycleError):
            t.delegate("c2", "c3", "agent-a", "sub", 1000)

    def test_enforces_hop_depth_and_fanout_limits(self):
        t = DelegationDagTracker(DelegationPolicy(max_depth=1, max_fanout=2, hop_overhead_ms=50))
        t.create_root("r", "a0", "plan", 2000)
        t.delegate("r", "c1", "a1", "work", 1000)
        t.delegate("r", "c2", "a2", "work", 1000)
        with self.assertRaises(DelegationLimitError):
            t.delegate("r", "c3", "a3", "work", 500)
        with self.assertRaises(DelegationLimitError):
            t.delegate("c1", "g1", "a4", "work", 500)

    def test_propagates_and_bounds_deadline_budgets(self):
        t = DelegationDagTracker(DelegationPolicy(hop_overhead_ms=200))
        t.create_root("r", "a0", "plan", 1000)
        t.consume_budget("r", 300)
        self.assertEqual(t.remaining_budget_ms("r"), 700)
        with self.assertRaises(DeadlineBudgetError):
            t.delegate("r", "c1", "a1", "work", 600)
        c1 = t.delegate("r", "c1", "a1", "work", 500)
        self.assertEqual(c1.allocated_budget_ms, 500)
        with self.assertRaises(DeadlineBudgetError):
            t.consume_budget("c1", 600)

    def test_enforces_capability_allowlist(self):
        t = DelegationDagTracker(DelegationPolicy(allowed_capabilities=("plan", "search")))
        t.create_root("r", "a0", "plan", 1000)
        with self.assertRaises(DelegationLimitError):
            t.delegate("r", "c1", "a1", "shell_exec", 500)

    def test_cli_demo_and_plan_file(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = main([])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["nodeCount"], 4)
        self.assertEqual(data["criticalPath"], ["task-root", "task-search", "task-verify"])

        with tempfile.TemporaryDirectory() as tmp:
            pp = os.path.join(tmp, "plan.json")
            with open(pp, "w", encoding="utf-8") as fh:
                json.dump({
                    "root": {"taskId": "rt", "agentId": "ag1", "capability": "root", "deadlineMs": 3000},
                    "edges": [{"parentTaskId": "rt", "taskId": "ch1", "toAgent": "ag2", "capability": "leaf", "budgetMs": 1500}],
                }, fh)
            buf2 = io.StringIO()
            with contextlib.redirect_stdout(buf2):
                rc2 = main(["--plan", pp])
            self.assertEqual(rc2, 0)
            self.assertEqual(json.loads(buf2.getvalue())["nodeCount"], 2)
