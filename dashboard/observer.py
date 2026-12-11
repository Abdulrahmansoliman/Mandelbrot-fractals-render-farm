import asyncio
import time
from contextlib import nullcontext
from copy import deepcopy
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import Response

from renderer.image_assembler import ImageAssembler
from statistics_lab.audit import audit_state


router = APIRouter()


def snapshot(coordinator, node=None, job_id=None):
    tasks = []
    counts = dict.fromkeys(("PENDING", "RUNNING", "COMPLETED", "FAILED"), 0)
    for task_id, record in coordinator.queue.tasks.items():
        counts[record["status"]] += 1
        tasks.append({
            **record["task"],
            "task_id": task_id,
            "status": record["status"],
            "worker_id": record["worker_id"],
            "completed_by": record.get("completed_by"),
            "attempt": record["attempts"],
            "attempt_limit": record.get("attempt_limit", coordinator.queue.max_attempts),
        })
    return {
        "observed_at": datetime.now(timezone.utc).isoformat(),
        "role": node.current_role if node else "Single coordinator",
        "term": node.current_term if node else None,
        "leader_id": node.current_leader if node else "node_1",
        "log_length": len(node.logs) if node else None,
        "commit_length": node.commit_length if node else None,
        "applied_length": coordinator.applied_length if node else None,
        "heartbeat_interval": node.heartbeat_interval if node else None,
        "storage": node.storage.get_metrics() if node else None,
        "event_loop_lag_ms": round(node.event_loop_lag_ms, 3) if node else None,
        "max_event_loop_lag_ms": round(node.max_event_loop_lag_ms, 3) if node else None,
        "replication_ack_age": {
            peer: max(0, time.monotonic() - received_at)
            for peer, (term, received_at) in node.replication_acks.items()
            if term == node.current_term and node.current_role == "Leader"
        } if node else {},
        "job_id": coordinator.job_id if node else job_id,
        "job": deepcopy(coordinator.job),
        "counts": counts,
        "max_attempts": coordinator.queue.max_attempts,
        "tasks": tasks,
    }


def read_tile(coordinator, job_id, task_id, current_job_id):
    if job_id != current_job_id:
        raise HTTPException(409, "The job changed; refresh the dashboard")
    record = coordinator.queue.tasks.get(task_id)
    if record is None:
        raise HTTPException(404, "Tile not found")
    if record["status"] != "COMPLETED":
        raise HTTPException(409, "This tile has no accepted result yet")
    return deepcopy(coordinator.job), deepcopy(record)


@router.get("/dashboard/snapshot")
async def get_snapshot(request: Request):
    coordinator = request.app.state.coordinator
    node = getattr(request.app.state, "node", None)
    with nullcontext() if node else coordinator.lock:
        return snapshot(coordinator, node, getattr(request.app.state, "preview_job_id", None))


@router.get("/dashboard/tiles/{task_id}")
async def get_tile(request: Request, task_id: int, job_id: str = Query(min_length=1)):
    coordinator = request.app.state.coordinator
    node = getattr(request.app.state, "node", None)
    current_job_id = coordinator.job_id if node else request.app.state.preview_job_id
    with nullcontext() if node else coordinator.lock:
        job, record = read_tile(coordinator, job_id, task_id, current_job_id)
    png = await asyncio.to_thread(ImageAssembler(job).tile_to_png, record)
    return Response(png, media_type="image/png", headers={"Cache-Control": "no-store"})


@router.get("/dashboard/audit")
async def get_audit(request: Request):
    coordinator = request.app.state.coordinator
    node = getattr(request.app.state, "node", None)
    with nullcontext() if node else coordinator.lock:
        return audit_state(coordinator, node)
