import json
import time
from contextlib import contextmanager
from threading import RLock
from uuid import UUID, uuid4

import requests
from pydantic import BaseModel, ConfigDict, Field

from cluster.manager import ClusterManager
from coordinator.job import RenderJob


class SimulationSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    worker_count: int = Field(default=3, ge=1, le=16)
    task_timeout: float = Field(default=30, ge=5, le=3600)
    job: RenderJob | None = None


class SimulationManager:
    def __init__(self, manager):
        self.manager = manager
        self.root = manager.database_dir.resolve() / "simulations"
        self.events_root = manager.event_dir.parent
        self.lock = RLock()
        self.phase = "stopped"
        self.error = None
        self.settings = SimulationSettings(worker_count=manager.worker_manager.worker_count,
                                           task_timeout=manager.task_timeout, job=manager.job)
        saved = self.root / "current.json"
        if saved.exists():
            data = json.loads(saved.read_text(encoding="utf-8"))
            experiment = UUID(data["experiment"]).hex
            self.settings = SimulationSettings.model_validate(data["settings"])
            manager.events.close()
            self.manager = self._build(self.root / experiment, experiment)

    def _build(self, database_dir, simulation_id=None):
        return ClusterManager(
            nodes=self.manager.nodes, database_dir=database_dir, mode=self.manager.mode,
            worker_count=self.settings.worker_count, task_timeout=self.settings.task_timeout,
            job=self.settings.job.model_dump(mode="json") if self.settings.job else None,
            events_root=self.events_root,
            simulation_id=simulation_id or self.manager.simulation_id,
        )

    def get_info(self):
        return {"phase": self.phase, "error": self.error, "run_id": self.manager.run_id,
                "simulation_id": self.manager.simulation_id,
                "startup": self.manager.get_startup_status(),
                "settings": self.settings.model_dump(mode="json"), "mode": self.manager.mode,
                "coordinator_count": len(self.manager.nodes)}

    @contextmanager
    def access(self):
        with self.lock:
            yield self.manager

    def _check_run(self, run_id):
        if run_id != self.manager.run_id:
            raise ValueError("The simulation changed. Refresh its status before trying again.")

    def _start(self, submit_job=False):
        self.error = None
        try:
            self.manager.start()
            if submit_job and self.settings.job and self.manager.mode == "raft":
                self.phase = "electing"
                self._create_job()
            self.phase = "running"
        except Exception as error:
            self.manager.stop()
            self.error = str(error)
            self.phase = "failed"
            raise

    def start_initial(self):
        with self.lock:
            self.phase = "starting"
            self._start()

    def start_new(self, settings, run_id):
        settings = SimulationSettings.model_validate(settings)
        if settings.job is None:
            raise ValueError("Choose a rendering job for the new simulation")
        with self.lock:
            self._check_run(run_id)
            experiment = uuid4().hex
            directory = self.root / experiment
            directory.mkdir(parents=True)
            saved = {"experiment": experiment, "settings": settings.model_dump(mode="json")}
            temporary = self.root / "current.tmp"
            temporary.write_text(json.dumps(saved, indent=2), encoding="utf-8")
            self.phase = "starting"
            self.manager.stop()
            self.settings = settings
            self.manager = self._build(directory, experiment)
            temporary.replace(self.root / "current.json")
            self._start(submit_job=True)
            return self.get_info()

    def restart(self, run_id):
        with self.lock:
            self._check_run(run_id)
            self.phase = "restarting"
            self.manager.stop()
            self.manager = self._build(self.manager.database_dir)
            self._start(submit_job=True)
            return self.get_info()

    def stop(self, run_id=None):
        with self.lock:
            if run_id is not None:
                self._check_run(run_id)
            self.phase = "stopping"
            self.manager.stop()
            self.phase = "stopped"
            return self.get_info()

    def _create_job(self):
        deadline = time.monotonic() + 30
        with requests.Session() as client:
            client.trust_env = False
            while time.monotonic() < deadline:
                for url in self.manager.nodes.values():
                    try:
                        response = client.get(url + "/dashboard/snapshot", timeout=1)
                        response.raise_for_status()
                        state = response.json()
                    except (requests.RequestException, ValueError):
                        continue
                    if state["role"] != "Leader":
                        continue
                    if state["job"] is not None:
                        return
                    self.phase = "creating_job"
                    response = client.post(url + "/jobs", json=self.settings.job.model_dump(mode="json"), timeout=20)
                    response.raise_for_status()
                    return
                time.sleep(0.1)
        raise RuntimeError("No leader was elected within 30 seconds. Restart the saved simulation to retry.")
