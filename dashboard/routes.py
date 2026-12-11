from pathlib import Path

from fastapi import APIRouter, HTTPException, Path as PathParameter, Query
from fastapi.responses import FileResponse, Response
from fastapi.staticfiles import StaticFiles

from coordinator.job import RenderJob
from dashboard.gateway import DashboardGateway
from dashboard.history_routes import install_history
from task.requests import CompletionResend, FailedTaskRetry


class DashboardTaskRetry(FailedTaskRetry):
    run_id: str


class DashboardCompletionResend(CompletionResend):
    run_id: str


def install_dashboard(app, simulation):
    static = Path(__file__).parent / "static"
    install_history(app, simulation.events_root)
    router = APIRouter(prefix="/dashboard", tags=["Dashboard"])

    @router.get("/state")
    def state():
        return simulation.dashboard_state()

    @router.post("/jobs")
    def create_job(job: RenderJob):
        with simulation.access() as manager:
            return DashboardGateway(manager).leader_request("POST", "/jobs", json=job.model_dump(mode="json")).json()

    @router.post("/tasks/{task_id}/retry")
    def retry_failed_task(request: DashboardTaskRetry, task_id: int = PathParameter(ge=0)):
        with simulation.access() as manager:
            if request.run_id != manager.run_id:
                raise HTTPException(409, "The simulation changed. Refresh before retrying a task.")
            if not manager.running or simulation.phase != "running":
                raise HTTPException(409, "Start the simulation before retrying a task.")
            response = DashboardGateway(manager).leader_request(
                "POST", f"/tasks/{task_id}/retry", json=request.model_dump(exclude={"run_id"}))
            return response.json()

    @router.post("/tasks/{task_id}/resend-completion")
    def resend_completion(request: DashboardCompletionResend, task_id: int = PathParameter(ge=0)):
        with simulation.access() as manager:
            if request.run_id != manager.run_id:
                raise HTTPException(409, "The simulation changed. Refresh before resending a completion.")
            if not manager.running or simulation.phase != "running":
                raise HTTPException(409, "Resume or start the simulation before resending a completion.")
            if manager.mode != "raft":
                raise HTTPException(409, "Completion resend is available in Raft mode")
            return DashboardGateway(manager).leader_request(
                "POST", f"/tasks/{task_id}/resend-completion",
                json=request.model_dump(exclude={"run_id"})).json()

    @router.get("/tiles/{task_id}")
    def tile(task_id: int, node_id: str, job_id: str = Query(min_length=1)):
        with simulation.access() as manager:
            response = DashboardGateway(manager).proxy(node_id, "GET", f"/dashboard/tiles/{task_id}",
                                                       timeout=5, params={"job_id": job_id})
        return Response(response.content, media_type="image/png",
                        headers={"Cache-Control": "no-store"})

    @router.get("/image")
    def image(download: bool = False):
        with simulation.access() as manager:
            response = DashboardGateway(manager).leader_request("GET", "/jobs/image", params={"download": download})
        return Response(response.content, media_type="image/png", headers={
            "Content-Disposition": response.headers.get("Content-Disposition", "inline"),
            "Cache-Control": "no-store",
        })

    @app.get("/", include_in_schema=False)
    def index():
        return FileResponse(static / "index.html", headers={"Cache-Control": "no-cache"})

    app.include_router(router)
    app.mount("/dashboard/static", StaticFiles(directory=static), name="dashboard-static")
