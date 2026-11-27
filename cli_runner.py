import asyncio
import json
from pathlib import Path
import httpx
from rich.console import Console
from rich.table import Table
from rich.panel import Panel
from main import app

console = Console()

async def main():
    console.print(Panel.fit("[bold cyan]CHRONOS-GRID[/bold cyan] — Distributed DAG Orchestrator, Chaos Engine & AI Triage", border_style="cyan"))

    pipeline_path = Path("pipeline.json")
    tasks_payload = json.loads(pipeline_path.read_text(encoding="utf-8"))

    # Route worker HTTP requests directly into FastAPI in-memory for offline execution
    orig_client = httpx.AsyncClient
    httpx.AsyncClient = lambda *args, **kwargs: orig_client(transport=httpx.ASGITransport(app=app), **kwargs)

    async with orig_client(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        reg = await client.post("/api/v1/pipeline/register", json=tasks_payload)
        console.print(f"[green]✓ Loaded & Registered {reg.json()['task_count']} tasks from pipeline.json[/green]")

        console.print("[yellow]⚡ Executing topological waves with 4 workers & 15% chaos fault injection...[/yellow]\n")
        res = await client.post("/api/v1/pipeline/execute", json={"max_workers": 4, "chaos_drop_rate": 0.15})
        data = res.json()

    summary = data["summary"]
    tasks = data["tasks"]

    table = Table(title="Execution Telemetry & AI Root-Cause Triage Report", show_lines=True)
    table.add_column("Task ID", style="bold white")
    table.add_column("Dependencies", style="dim")
    table.add_column("Status", justify="center")
    table.add_column("Attempts", justify="center")
    table.add_column("Latency (ms)", justify="right")
    table.add_column("AI Triage Bucket", style="magenta")

    for t in tasks:
        status = t["status"]
        color = "green" if status == "PASSED" else ("red" if status == "FAILED" else "yellow")
        deps = ", ".join(t["depends_on"]) if t["depends_on"] else "ROOT"
        table.add_row(
            t["task_id"],
            deps,
            f"[{color}]{status}[/{color}]",
            str(t["attempts"]),
            f"{t['latency_ms']:.1f}",
            t["triage_bucket"] or "—",
        )

    console.print(table)
    console.print(
        Panel(
            f"[bold]Waves Executed:[/bold] {summary['waves_executed']}  |  "
            f"[green]Passed:[/green] {summary['passed']}  |  "
            f"[red]Failed:[/red] {summary['failed']}  |  "
            f"[yellow]Skipped:[/yellow] {summary['skipped']}  |  "
            f"[cyan]Total Wall Time:[/cyan] {summary['total_wall_time_ms']} ms",
            title="Cluster Execution Summary",
            border_style="green",
        )
    )

if __name__ == "__main__":
    asyncio.run(main())