from collections import deque, defaultdict
from typing import Dict, List, Set

class DAGValidationError(Exception):
    """Raised when a cyclic dependency or missing node is found in the execution graph."""
    pass

class DependencyGraph:
    def __init__(self):
        self.adj: Dict[str, List[str]] = defaultdict(list)
        self.in_degree: Dict[str, int] = {}
        self.nodes: Set[str] = set()

    def add_task(self, task_id: str, depends_on: List[str] | None = None) -> None:
        self.nodes.add(task_id)
        if task_id not in self.in_degree:
            self.in_degree[task_id] = 0

        for parent in (depends_on or []):
            self.nodes.add(parent)
            if parent not in self.in_degree:
                self.in_degree[parent] = 0
            self.adj[parent].append(task_id)
            self.in_degree[task_id] += 1

    def get_execution_waves(self) -> List[List[str]]:
        """
        Groups tasks into parallel execution waves using Kahn's Topological Sort.
        Tasks in the same wave have zero unmet dependencies and can run concurrently.
        """
        in_deg = dict(self.in_degree)
        queue = deque([node for node, deg in in_deg.items() if deg == 0])
        waves: List[List[str]] = []
        visited_count = 0

        while queue:
            wave_size = len(queue)
            current_wave: List[str] = []
            for _ in range(wave_size):
                curr = queue.popleft()
                current_wave.append(curr)
                visited_count += 1
                for neighbor in self.adj[curr]:
                    in_deg[neighbor] -= 1
                    if in_deg[neighbor] == 0:
                        queue.append(neighbor)
            waves.append(current_wave)

        if visited_count != len(self.nodes):
            raise DAGValidationError("Cyclic dependency detected in task/test pipeline!")

        return waves

if __name__ == "__main__":
    dag = DependencyGraph()
    dag.add_task("health_check")
    dag.add_task("auth_login", depends_on=["health_check"])
    dag.add_task("fetch_catalog", depends_on=["health_check"])
    dag.add_task("create_order", depends_on=["auth_login", "fetch_catalog"])
    dag.add_task("verify_payment", depends_on=["create_order"])
    print("Parallel Execution Waves:", dag.get_execution_waves())