from typing import Literal

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import StreamingResponse

from events.history import EventHistory


def install_history(app, events_root):
    history = EventHistory(events_root)
    router = APIRouter(prefix="/dashboard/history", tags=["History"])

    @router.get("")
    def simulations():
        return {"simulations": history.list_simulations()}

    @router.get("/{simulation_id}/events")
    def events(simulation_id: str, snapshot: int | None = Query(default=None, ge=0),
               offset: int = Query(default=0, ge=0), limit: int = Query(default=200, ge=1, le=500),
               kind: Literal["all", "important", "network", "raft", "queue", "process"] = "all",
               actor: str = Query(default="", max_length=100), task_id: int | None = Query(default=None, ge=0),
               search: str = Query(default="", max_length=200)):
        try:
            return history.read(simulation_id, snapshot, offset, limit, kind, actor, task_id, search)
        except ValueError as error:
            raise HTTPException(404, "No saved history exists for this simulation") from error

    @router.get("/{simulation_id}/export")
    def export(simulation_id: str, format: Literal["txt", "jsonl"] = "txt",
               snapshot: int | None = Query(default=None, ge=0)):
        try:
            identifier = history.get_simulation(simulation_id)["simulation_id"]
            if snapshot is None:
                snapshot = history.refresh(identifier)
        except ValueError as error:
            raise HTTPException(404, "No saved history exists for this simulation") from error
        return StreamingResponse(history.export(identifier, snapshot, format), media_type="text/plain",
                                 headers={"Content-Disposition": f'attachment; filename="simulation-{identifier}.{format}"',
                                          "Cache-Control": "no-store"})

    app.include_router(router)
