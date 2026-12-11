"""Core A2A multi-hop delegation DAG tracker, cycle detector, and deadline budget propagator."""
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Sequence, Set, Tuple


class DelegationError(ValueError):
    """Base error for A2A delegation DAG violations."""


class DelegationCycleError(DelegationError):
    """Raised when a delegation edge would introduce a cycle."""


class DelegationLimitError(DelegationError):
    """Raised when hop-depth, fanout, total-node, or capability limits are exceeded."""


class DeadlineBudgetError(DelegationError):
    """Raised when requested or elapsed time exceeds remaining parent deadline budget."""


@dataclass(frozen=True)
class DelegationPolicy:
    max_depth: int = 4
    max_fanout: int = 5
    max_total_nodes: int = 50
    hop_overhead_ms: int = 50
    allow_agent_reentry: bool = False
    allowed_capabilities: Optional[Tuple[str, ...]] = None


@dataclass
class DelegationNode:
    task_id: str
    root_task_id: str
    parent_task_id: Optional[str]
    agent_id: str
    capability: str
    depth: int
    allocated_budget_ms: int
    consumed_ms: int = 0
    children: List[str] = field(default_factory=list)
    status: str = "active"

    @property
    def remaining_ms(self) -> int:
        return max(0, self.allocated_budget_ms - self.consumed_ms)


@dataclass(frozen=True)
class SubtreeSummary:
    root_task_id: str
    node_count: int
    max_depth: int
    agents_involved: Tuple[str, ...]
    total_consumed_ms: int
    min_remaining_ms: int


class DelegationDagTracker:
    """Tracks cross-agent A2A delegation trees with budget propagation and cycle prevention."""

    def __init__(self, policy: Optional[DelegationPolicy] = None) -> None:
        self.policy = policy or DelegationPolicy()
        if self.policy.max_depth < 0 or self.policy.max_fanout <= 0 or self.policy.hop_overhead_ms < 0:
            raise ValueError("Invalid DelegationPolicy bounds")
        self._nodes: Dict[str, DelegationNode] = {}

    def _require(self, task_id: str) -> DelegationNode:
        if task_id not in self._nodes:
            raise DelegationError(f"Unknown task_id '{task_id}'")
        return self._nodes[task_id]

    def _ancestor_chain(self, task_id: str) -> List[DelegationNode]:
        chain: List[DelegationNode] = []
        cur_id: Optional[str] = task_id
        visited: Set[str] = set()
        while cur_id is not None:
            if cur_id in visited:
                raise DelegationCycleError(f"Task cycle detected at '{cur_id}'")
            visited.add(cur_id)
            node = self._require(cur_id)
            chain.append(node)
            cur_id = node.parent_task_id
        chain.reverse()
        return chain

    def create_root(
        self,
        task_id: str,
        agent_id: str,
        capability: str,
        deadline_ms: int,
    ) -> DelegationNode:
        if task_id in self._nodes:
            raise DelegationError(f"Task '{task_id}' already exists")
        if deadline_ms <= 0:
            raise DeadlineBudgetError("Root deadline_ms must be positive")
        if self.policy.allowed_capabilities is not None and capability not in self.policy.allowed_capabilities:
            raise DelegationLimitError(f"Capability '{capability}' is not permitted by policy")
        node = DelegationNode(
            task_id=task_id,
            root_task_id=task_id,
            parent_task_id=None,
            agent_id=agent_id,
            capability=capability,
            depth=0,
            allocated_budget_ms=deadline_ms,
        )
        self._nodes[task_id] = node
        return node

    def delegate(
        self,
        parent_task_id: str,
        child_task_id: str,
        to_agent: str,
        capability: str,
        requested_budget_ms: Optional[int] = None,
    ) -> DelegationNode:
        parent = self._require(parent_task_id)
        if child_task_id in self._nodes:
            raise DelegationCycleError(f"Task ID '{child_task_id}' already exists in DAG")
        if parent.status != "active":
            raise DelegationError(f"Cannot delegate from non-active task '{parent_task_id}'")

        if self.policy.allowed_capabilities is not None and capability not in self.policy.allowed_capabilities:
            raise DelegationLimitError(f"Capability '{capability}' is not permitted by policy")

        next_depth = parent.depth + 1
        if next_depth > self.policy.max_depth:
            raise DelegationLimitError(
                f"Delegation depth {next_depth} exceeds max_depth {self.policy.max_depth}"
            )
        if len(parent.children) >= self.policy.max_fanout:
            raise DelegationLimitError(
                f"Parent '{parent_task_id}' reached max_fanout {self.policy.max_fanout}"
            )

        root_nodes = self._subtree_nodes(parent.root_task_id)
        if len(root_nodes) >= self.policy.max_total_nodes:
            raise DelegationLimitError(
                f"Delegation tree '{parent.root_task_id}' reached max_total_nodes {self.policy.max_total_nodes}"
            )

        ancestors = self._ancestor_chain(parent_task_id)
        if not self.policy.allow_agent_reentry:
            ancestor_agents = {n.agent_id for n in ancestors}
            if to_agent in ancestor_agents:
                path_str = " -> ".join(n.agent_id for n in ancestors) + f" -> {to_agent}"
                raise DelegationCycleError(f"Circular agent delegation detected: {path_str}")

        max_child_budget = parent.remaining_ms - self.policy.hop_overhead_ms
        if max_child_budget <= 0:
            raise DeadlineBudgetError(
                f"Parent '{parent_task_id}' remaining budget ({parent.remaining_ms} ms) cannot cover hop overhead ({self.policy.hop_overhead_ms} ms)"
            )
        alloc = max_child_budget if requested_budget_ms is None else requested_budget_ms
        if alloc <= 0:
            raise DeadlineBudgetError("Child allocated budget must be positive")
        if alloc > max_child_budget:
            raise DeadlineBudgetError(
                f"Requested budget {alloc} ms exceeds available parent budget {max_child_budget} ms"
            )

        child = DelegationNode(
            task_id=child_task_id,
            root_task_id=parent.root_task_id,
            parent_task_id=parent_task_id,
            agent_id=to_agent,
            capability=capability,
            depth=next_depth,
            allocated_budget_ms=alloc,
        )
        self._nodes[child_task_id] = child
        parent.children.append(child_task_id)
        return child

    def consume_budget(self, task_id: str, elapsed_ms: int) -> int:
        if elapsed_ms < 0:
            raise ValueError("elapsed_ms cannot be negative")
        node = self._require(task_id)
        if node.consumed_ms + elapsed_ms > node.allocated_budget_ms:
            node.consumed_ms = node.allocated_budget_ms
            node.status = "timed_out"
            raise DeadlineBudgetError(f"Task '{task_id}' exhausted its {node.allocated_budget_ms} ms deadline budget")
        node.consumed_ms += elapsed_ms
        return node.remaining_ms

    def complete_task(self, task_id: str) -> DelegationNode:
        node = self._require(task_id)
        node.status = "completed"
        return node

    def remaining_budget_ms(self, task_id: str) -> int:
        return self._require(task_id).remaining_ms

    def _subtree_nodes(self, task_id: str) -> List[DelegationNode]:
        root = self._require(task_id)
        result: List[DelegationNode] = []
        stack = [root]
        while stack:
            cur = stack.pop()
            result.append(cur)
            for cid in reversed(cur.children):
                stack.append(self._nodes[cid])
        return result

    def critical_path(self, root_task_id: str) -> Tuple[str, ...]:
        """Return the task_id path with the highest allocated budget/depth weight."""
        self._require(root_task_id)

        def _dfs(tid: str) -> Tuple[int, Tuple[str, ...]]:
            node = self._nodes[tid]
            if not node.children:
                return node.allocated_budget_ms, (tid,)
            best_score = -1
            best_tail: Tuple[str, ...] = ()
            for cid in node.children:
                sc, tail = _dfs(cid)
                if sc > best_score:
                    best_score = sc
                    best_tail = tail
            return node.allocated_budget_ms + best_score, (tid,) + best_tail

        _, path = _dfs(root_task_id)
        return path

    def subtree_summary(self, task_id: str) -> SubtreeSummary:
        nodes = self._subtree_nodes(task_id)
        return SubtreeSummary(
            root_task_id=task_id,
            node_count=len(nodes),
            max_depth=max(n.depth for n in nodes),
            agents_involved=tuple(sorted({n.agent_id for n in nodes})),
            total_consumed_ms=sum(n.consumed_ms for n in nodes),
            min_remaining_ms=min(n.remaining_ms for n in nodes),
        )

    def export_adjacency(self, root_task_id: str) -> Dict[str, List[str]]:
        nodes = self._subtree_nodes(root_task_id)
        return {n.task_id: list(n.children) for n in nodes}
