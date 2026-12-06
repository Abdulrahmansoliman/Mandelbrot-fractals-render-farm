from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException


def create_app(manager):
    @asynccontextmanager
    async def lifespan(app):
        try:
            manager.start()
            yield
        finally:
            manager.stop()

    app = FastAPI(lifespan=lifespan)

    @app.get("/cluster/status")
    def get_status():
        return manager.get_status()

    @app.post("/nodes/{node_id}/kill")
    def kill_node(node_id: str):
        try:
            killed = manager.kill_node(node_id)
        except ValueError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except (OSError, RuntimeError) as error:
            raise HTTPException(status_code=503, detail=str(error)) from error
        return {"node_id": node_id, "killed": killed}

    @app.post("/nodes/{node_id}/restart")
    def restart_node(node_id: str):
        try:
            restarted = manager.restart_node(node_id)
        except ValueError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except (OSError, RuntimeError) as error:
            raise HTTPException(status_code=503, detail=str(error)) from error
        return {"node_id": node_id, "restarted": restarted}

    @app.post("/workers/{worker_id}/kill")
    def kill_worker(worker_id: str):
        try:
            killed = manager.kill_worker(worker_id)
        except ValueError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except RuntimeError as error:
            raise HTTPException(status_code=503, detail=str(error)) from error
        return {"worker_id": worker_id, "killed": killed}

    @app.post("/workers/{worker_id}/restart")
    def restart_worker(worker_id: str):
        try:
            restarted = manager.restart_worker(worker_id)
        except ValueError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except (OSError, RuntimeError) as error:
            raise HTTPException(status_code=503, detail=str(error)) from error
        return {"worker_id": worker_id, "restarted": restarted}

    return app
