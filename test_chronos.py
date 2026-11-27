import asyncio
import httpx
import pytest
from dag_engine import DependencyGraph, DAGValidationError
from storage import StateStore
from worker_pool import ChronosOrchestrator
from main import app

def test_topological_waves():
    dag = DependencyGraph()
    dag.add_task("auth")
    dag.add_task("catalog")
    dag.add_task("checkout", depends_on=["auth", "catalog"])
    waves = dag.get_execution_waves()
    assert set(waves[0]) == {"auth", "catalog"}
    assert waves[1] == ["checkout"]

def test_cycle_detection():
    dag = DependencyGraph()
    dag.add_task("A", depends_on=["B"])
    dag.add_task("B", depends_on=["A"])
    with pytest.raises(DAGValidationError):
        dag.get_execution_waves()

def test_end_to_end_zero_chaos(tmp_path, monkeypatch):
    async def run_flow():
        isolated_store = StateStore(str(tmp_path / "test_chronos.db"))
        import main
        monkeypatch.setattr(main, "store", isolated_store)

        # Route outbound worker httpx calls directly into FastAPI in-memory
        orig_client = httpx.AsyncClient
        monkeypatch.setattr(
            httpx,
            "AsyncClient",
            lambda *args, **kwargs: orig_client(transport=httpx.ASGITransport(app=app), **kwargs),
        )

        async with orig_client(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            payload = [
                {"task_id": "t1", "target_url": "http://test/mock/health", "depends_on": []},
                {"task_id": "t2", "target_url": "http://test/mock/auth", "depends_on": ["t1"]},
            ]
            reg = await client.post("/api/v1/pipeline/register", json=payload)
            assert reg.status_code == 200

            res = await client.post("/api/v1/pipeline/execute", json={"max_workers": 2, "chaos_drop_rate": 0.0})
            assert res.status_code == 200
            assert res.json()["summary"]["passed"] == 2

    asyncio.run(run_flow())