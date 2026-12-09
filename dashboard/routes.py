from pathlib import Path

from fastapi import APIRouter, Query
from fastapi.responses import FileResponse, Response
from fastapi.staticfiles import StaticFiles

from coordinator.job import RenderJob
from dashboard.gateway import DashboardGateway
from dashboard.history_routes import install_history


def install_dashboard(app, simulation):
    static = Path(__file__).parent / "static"
    install_history(app, simulation.events_root)
    router = APIRouter(prefix="/dashboard", tags=["Dashboard"])

    @router.get("/state")
    def state():
        with simulation.access() as manager:
            return DashboardGateway(manager).get_state()

    @router.post("/jobs")
    def create_job(job: RenderJob):
        with simulation.access() as manager:
            return DashboardGateway(manager).leader_request("POST", "/jobs", json=job.model_dump(mode="json")).json()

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
