from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel
from fastapi.responses import JSONResponse
from statistics_lab.benchmark import BenchmarkService
from statistics_lab.routes import install_statistics
from cluster.simulation import SimulationManager, SimulationSettings
from coordinator.job import RenderJob
from dashboard.routes import install_dashboard
from dashboard.auth import install_auth, read_credentials
from cluster.network_routes import install_network_routes


class RunRequest(BaseModel):
    run_id: str


class NewSimulation(SimulationSettings):
    run_id: str
    job: RenderJob


def create_app(manager, auto_start=True):
    credentials = read_credentials()
    simulation = SimulationManager(manager)
    benchmarks = BenchmarkService(simulation)

    @asynccontextmanager
    async def lifespan(app):
        try:
            if auto_start:
                simulation.start_initial()
            yield
        finally:
            benchmarks.close()
            simulation.stop()

    app = FastAPI(lifespan=lifespan)
    app.state.simulation = simulation
    app.state.benchmarks = benchmarks
    install_statistics(app, benchmarks, simulation.events_root)

    @app.middleware("http")
    async def protect_comparison(request, call_next):
        if simulation.benchmark_running and request.method != "GET" and not request.url.path.startswith("/benchmarks/"):
            return JSONResponse({"detail": "A comparison is running. Cancel it or wait before changing the live simulation."}, status_code=409)
        if simulation.phase in ("paused", "pausing") and request.method != "GET" and request.url.path not in (
            "/simulation/pause", "/simulation/resume", "/simulation/stop", "/simulation/new", "/simulation/restart", "/simulation/chaos/cancel"
        ):
            return JSONResponse({"detail": "Resume the simulation before changing its processes or network."}, status_code=409)
        return await call_next(request)
    install_dashboard(app, simulation)
    install_network_routes(app, simulation)

    @app.get("/simulation")
    def simulation_status():
        return simulation.get_info()

    @app.post("/simulation/new")
    def new_simulation(request: NewSimulation):
        try:
            return simulation.start_new(request.model_dump(exclude={"run_id"}), request.run_id)
        except ValueError as error:
            raise HTTPException(409, str(error)) from error
        except Exception as error:
            raise HTTPException(503, f"Could not start the simulation: {error}") from error

    @app.post("/simulation/restart")
    def restart_simulation(request: RunRequest):
        try:
            return simulation.restart(request.run_id)
        except ValueError as error:
            raise HTTPException(409, str(error)) from error
        except Exception as error:
            raise HTTPException(503, f"Could not restart the simulation: {error}") from error

    @app.post("/simulation/stop")
    def stop_simulation(request: RunRequest):
        try:
            return simulation.stop(request.run_id)
        except ValueError as error:
            raise HTTPException(409, str(error)) from error

    @app.post("/simulation/pause")
    def pause_simulation(request: RunRequest):
        try:
            return simulation.pause(request.run_id)
        except ValueError as error:
            raise HTTPException(409, str(error)) from error
        except Exception as error:
            raise HTTPException(503, f"Could not pause the simulation: {error}") from error

    @app.post("/simulation/resume")
    def resume_simulation(request: RunRequest):
        try:
            return simulation.resume(request.run_id)
        except ValueError as error:
            raise HTTPException(409, str(error)) from error
        except Exception as error:
            raise HTTPException(503, f"Could not resume the simulation: {error}") from error

    @app.post("/simulation/chaos/cancel")
    def cancel_chaos(request: RunRequest):
        try:
            return simulation.cancel_chaos(request.run_id)
        except ValueError as error:
            raise HTTPException(409, str(error)) from error

    @app.get("/events")
    def get_events(after: int = Query(default=0, ge=0), limit: int = Query(default=100, ge=1, le=500)):
        try:
            return simulation.observe().get_events(after, limit)
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error

    @app.get("/cluster/status")
    def get_status():
        return simulation.observe().get_status()

    @app.post("/nodes/{node_id}/kill")
    def kill_node(node_id: str):
        try:
            with simulation.access() as current:
                killed = current.kill_node(node_id)
        except ValueError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except (OSError, RuntimeError) as error:
            raise HTTPException(status_code=503, detail=str(error)) from error
        return {"node_id": node_id, "killed": killed}

    @app.post("/nodes/{node_id}/restart")
    def restart_node(node_id: str):
        try:
            with simulation.access() as current:
                restarted = current.restart_node(node_id)
        except ValueError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except (OSError, RuntimeError) as error:
            raise HTTPException(status_code=503, detail=str(error)) from error
        return {"node_id": node_id, "restarted": restarted}

    @app.post("/workers/{worker_id}/kill")
    def kill_worker(worker_id: str):
        try:
            with simulation.access() as current:
                killed = current.kill_worker(worker_id)
        except ValueError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except RuntimeError as error:
            raise HTTPException(status_code=503, detail=str(error)) from error
        return {"worker_id": worker_id, "killed": killed}

    @app.post("/workers/{worker_id}/restart")
    def restart_worker(worker_id: str):
        try:
            with simulation.access() as current:
                restarted = current.restart_worker(worker_id)
        except ValueError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except (OSError, RuntimeError) as error:
            raise HTTPException(status_code=503, detail=str(error)) from error
        return {"worker_id": worker_id, "restarted": restarted}

    install_auth(app, credentials)
    return app
