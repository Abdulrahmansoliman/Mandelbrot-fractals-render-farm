from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel
from cluster.simulation import SimulationManager, SimulationSettings
from coordinator.job import RenderJob
from dashboard.routes import install_dashboard


class RunRequest(BaseModel):
    run_id: str


class NewSimulation(SimulationSettings):
    run_id: str
    job: RenderJob


def create_app(manager, auto_start=True):
    simulation = SimulationManager(manager)

    @asynccontextmanager
    async def lifespan(app):
        try:
            if auto_start:
                simulation.start_initial()
            yield
        finally:
            simulation.stop()

    app = FastAPI(lifespan=lifespan)
    app.state.simulation = simulation
    install_dashboard(app, simulation)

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

    @app.get("/events")
    def get_events(after: int = Query(default=0, ge=0), limit: int = Query(default=100, ge=1, le=500)):
        try:
            with simulation.access() as current:
                return current.get_events(after, limit)
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error

    @app.get("/cluster/status")
    def get_status():
        with simulation.access() as current:
            return current.get_status()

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

    return app
