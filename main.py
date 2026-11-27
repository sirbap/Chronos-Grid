import random
import asyncio
from typing import List, Optional
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from storage import StateStore
from worker_pool import ChronosOrchestrator
from dag_engine import DAGValidationError

app = FastAPI(
    title="Chronos-Grid: Distributed Task & Test Orchestrator",
    description="DAG-based parallel test & job execution engine with chaos fault injection and AI root-cause triage.",
    version="1.0.0",
)

store = StateStore("chronos_grid.db")

class TaskSpec(BaseModel):
    task_id: str
    suite_name: str = "core_e2e_suite"
    task_type: str = "API_CONTRACT"
    target_url: str
    expected_status: int = 200
    depends_on: List[str] = Field(default_factory=list)
    max_retries: int = 2

class RunRequest(BaseModel):
    max_workers: int = Field(default=4, ge=1, le=32)
    chaos_drop_rate: float = Field(default=0.15, ge=0.0, le=1.0)

# --- Master Orchestrator Control Endpoints ---

@app.post("/api/v1/pipeline/register", tags=["Orchestrator"])
def register_pipeline(tasks: List[TaskSpec]):
    for t in tasks:
        store.upsert_task(
            task_id=t.task_id,
            suite_name=t.suite_name,
            task_type=t.task_type,
            target_url=t.target_url,
            expected_status=t.expected_status,
            depends_on=t.depends_on,
            max_retries=t.max_retries,
        )
    return {"status": "registered", "task_count": len(tasks)}

@app.post("/api/v1/pipeline/execute", tags=["Orchestrator"])
async def execute_pipeline(req: RunRequest):
    orchestrator = ChronosOrchestrator(
        store=store,
        max_workers=req.max_workers,
        chaos_drop_rate=req.chaos_drop_rate,
    )
    try:
        summary = await orchestrator.run_all()
        return {"summary": summary, "tasks": store.get_all_tasks()}
    except DAGValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

@app.get("/api/v1/pipeline/status", tags=["Orchestrator"])
def get_pipeline_status():
    return {"tasks": store.get_all_tasks()}

# --- Built-in Target Microservice Endpoints (For 100% Local Offline Testing) ---

@app.get("/mock/health", tags=["Target Microservices"])
async def mock_health():
    await asyncio.sleep(0.03)
    return {"service": "gateway", "status": "UP"}

@app.get("/mock/auth", tags=["Target Microservices"])
async def mock_auth():
    await asyncio.sleep(0.05)
    return {"token": "jwt_mock_98a7f6d", "expires_in": 3600}

@app.get("/mock/catalog", tags=["Target Microservices"])
async def mock_catalog():
    await asyncio.sleep(0.06)
    return {"items": ["laptop_rtx4060", "mechanical_kb", "nvme_1tb"]}

@app.get("/mock/checkout", tags=["Target Microservices"])
async def mock_checkout():
    await asyncio.sleep(0.08)
    # Simulates occasional upstream payment gateway 502 error (20% chance)
    if random.random() < 0.20:
        raise HTTPException(status_code=502, detail="Upstream UPI Gateway 502 Bad Gateway")
    return {"order_id": "ORD-2026-8841", "payment": "CONFIRMED"}

@app.get("/mock/notify", tags=["Target Microservices"])
async def mock_notify():
    await asyncio.sleep(0.04)
    return {"notification": "SENT"}