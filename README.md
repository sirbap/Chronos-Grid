# Chronos-Grid: Distributed DAG Task & Test Orchestrator with Chaos Injection & AI Triage

A headless, fault-tolerant distributed execution engine built with **Python, FastAPI, AsyncIO, SQLite (WAL), and Scikit-Learn / Ollama**—engineered for **SDE-1** (distributed scheduling, DAG resolution, concurrency, resilience) and **SDET** (automated API contract verification, chaos fault injection, root-cause failure triage) workflows.

## Architecture & Core Engineering Highlights
1. **DAG Topological Wave Scheduler (`dag_engine.py`):** Resolves directed acyclic task/test dependencies in $O(V + E)$ time using **Kahn's Algorithm**, detects circular deadlocks, and batches independent nodes into parallel execution waves.
2. **Thread-Safe WAL Persistence (`storage.py`):** Uses SQLite in **Write-Ahead Logging (WAL)** mode guarded by mutex locks to record per-attempt latency, retry counts, and tracebacks under concurrent worker load.
3. **Async Worker Pool & Chaos Proxy (`worker_pool.py`):** Dispatches parallel workers bounded by `asyncio.Semaphore`, injects configurable network drops/latency (`chaos_drop_rate`), retries transient failures with **exponential backoff + jitter**, and fails fast (`SKIPPED`) when upstream dependencies break.
4. **Two-Tier AI Failure Triage (`triage.py`):** Deduplicates failure stack traces in `<5ms` using **TF-IDF Cosine Similarity**, falling back to a local **Ollama LLM** for unseen exception signatures.

## Quickstart (Zero Manual UI Required)
```bash
# 1. Activate environment & install packages
python -m venv venv
venv\Scripts\activate
pip install fastapi uvicorn httpx scikit-learn rich pydantic

# 2. Run the automated CLI benchmark & live terminal dashboard
python cli_runner.py

# 3. (Optional) Launch interactive Swagger API docs at [http://127.0.0.1:8000/docs](http://127.0.0.1:8000/docs)
uvicorn main:app --reload

# Chronos-Grid: Distributed DAG Task & Test Orchestrator with Chaos Injection & AI Triage

A fault-tolerant execution engine built with **Python, FastAPI, AsyncIO, SQLite (WAL), and Scikit-Learn / Ollama** for **SDE-1** (distributed scheduling, graph algorithms, concurrency) and **SDET** (automated API contract testing, chaos engineering, failure triage) workflows.

## System Architecture
```text
+-------------------+      +------------------------+      +-------------------------+
|  pipeline.json /  | ---> |  FastAPI Master API    | ---> |  DAG Engine (Kahn's)    |
|  REST JSON Input  |      |  (/register, /execute) |      |  O(V+E) Wave Scheduler  |
+-------------------+      +------------------------+      +-------------------------+
                                                                        |
                                                                        v
+-------------------+      +------------------------+      +-------------------------+
|  SQLite (WAL)     | <--- |  AI Triage Engine      | <--- |  Async Worker Pool      |
|  Telemetry Store  |      |  (TF-IDF + Ollama LLM) |      |  + Chaos Proxy + Retry  |
+-------------------+      +------------------------+      +-------------------------+