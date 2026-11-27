import asyncio
import random
import time
from typing import Any, Dict, List
import httpx
from dag_engine import DependencyGraph
from storage import StateStore
from triage import FailureTriager

class ChronosOrchestrator:
    def __init__(self, store: StateStore, max_workers: int = 4, chaos_drop_rate: float = 0.0):
        self.store = store
        self.max_workers = max_workers
        self.chaos_drop_rate = chaos_drop_rate
        self.triager = FailureTriager()

    async def _execute_single_task(
        self,
        client: httpx.AsyncClient,
        sem: asyncio.Semaphore,
        task: Dict[str, Any],
        failed_tasks: set,
    ) -> None:
        task_id = task["task_id"]
        depends_on = task["depends_on"]

        # Fail-fast if any upstream parent task failed
        blocked_by = [p for p in depends_on if p in failed_tasks]
        if blocked_by:
            err = f"Skipped because parent dependency task failed in earlier wave: {blocked_by}"
            bucket = self.triager.classify_error(err)
            self.store.update_result(task_id, "SKIPPED", 0, 0.0, err, bucket)
            failed_tasks.add(task_id)
            return

        async with sem:
            max_retries = task["max_retries"]
            attempt = 0
            last_error = ""
            total_latency = 0.0

            while attempt <= max_retries:
                attempt += 1
                t0 = time.perf_counter()
                try:
                    # Chaos Fault Injection (simulates real-world network drops/503s)
                    if self.chaos_drop_rate > 0 and random.random() < self.chaos_drop_rate:
                        await asyncio.sleep(random.uniform(0.05, 0.15))
                        raise RuntimeError("ChaosProxyInjected: 503 Service Unavailable simulated drop")

                    resp = await client.get(task["target_url"], timeout=5.0)
                    elapsed_ms = (time.perf_counter() - t0) * 1000
                    total_latency += elapsed_ms

                    if resp.status_code == task["expected_status"]:
                        self.store.update_result(task_id, "PASSED", attempt, elapsed_ms)
                        return
                    else:
                        raise AssertionError(
                            f"Expected status {task['expected_status']} but received {resp.status_code}"
                        )

                except Exception as exc:
                    elapsed_ms = (time.perf_counter() - t0) * 1000
                    total_latency += elapsed_ms
                    last_error = f"{type(exc).__name__}: {exc}"

                    if attempt <= max_retries:
                        # Exponential backoff + jitter: 0.2s, 0.4s, 0.8s...
                        backoff = (0.2 * (2 ** (attempt - 1))) + random.uniform(0, 0.08)
                        await asyncio.sleep(backoff)

            # Exhausted all retries
            bucket = self.triager.classify_error(last_error)
            self.store.update_result(task_id, "FAILED", attempt, total_latency, last_error, bucket)
            failed_tasks.add(task_id)

    async def run_all(self) -> Dict[str, Any]:
        t_start = time.perf_counter()
        tasks = self.store.get_all_tasks()
        task_map = {t["task_id"]: t for t in tasks}

        dag = DependencyGraph()
        for t in tasks:
            dag.add_task(t["task_id"], t["depends_on"])

        waves = dag.get_execution_waves()
        sem = asyncio.Semaphore(self.max_workers)
        failed_tasks: set = set()

        async with httpx.AsyncClient() as client:
            for wave in waves:
                coros = [
                    self._execute_single_task(client, sem, task_map[tid], failed_tasks)
                    for tid in wave
                ]
                await asyncio.gather(*coros)

        total_ms = round((time.perf_counter() - t_start) * 1000, 2)
        final_tasks = self.store.get_all_tasks()
        summary = {
            "total_tasks": len(final_tasks),
            "passed": sum(1 for t in final_tasks if t["status"] == "PASSED"),
            "failed": sum(1 for t in final_tasks if t["status"] == "FAILED"),
            "skipped": sum(1 for t in final_tasks if t["status"] == "SKIPPED"),
            "waves_executed": len(waves),
            "total_wall_time_ms": total_ms,
        }
        return summary