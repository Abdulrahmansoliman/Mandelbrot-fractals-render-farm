import json
import time
from copy import deepcopy
from contextlib import contextmanager
from threading import RLock
from typing import Literal
from uuid import UUID, uuid4

import requests
from pydantic import BaseModel, ConfigDict, Field, model_validator

from cluster.runtime import create_manager
from cluster.limits import check_small_vm_limits
from cluster.chaos_plan import ChaosStep, validate_plan
from cluster.chaos_runner import ChaosRunner
from coordinator.job import RenderJob
from dashboard.gateway import DashboardGateway


class SimulationSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    worker_count: int = Field(default=3, ge=1, le=16)
    task_timeout: float = Field(default=30, ge=5, le=3600)
    speed_factor: Literal[1, 3, 6] = 1
    job: RenderJob | None = None
    chaos_plan: list[ChaosStep] = Field(default_factory=list, max_length=30)

    @model_validator(mode="after")
    def check_host_limits(self):
        check_small_vm_limits(self.worker_count, self.job)
        return self


class SimulationManager:
    def __init__(self, manager):
        self.manager = manager
        self.root = manager.database_dir.resolve() / "simulations"
        self.events_root = manager.event_dir.parent
        self.lock = RLock()
        self.observation_lock = RLock()
        self.phase = "stopped"
        self.error = None
        self.chaos = None
        self.paused_state = None
        self.benchmark_running = False
        self.settings = SimulationSettings(worker_count=manager.worker_manager.worker_count,
                                           task_timeout=manager.task_timeout, job=manager.job,
                                           speed_factor=manager.speed_factor)
        saved = self.root / "current.json"
        if saved.exists():
            data = json.loads(saved.read_text(encoding="utf-8"))
            experiment = UUID(data["experiment"]).hex
            self.settings = SimulationSettings.model_validate(data["settings"])
            manager.events.close()
            self.manager = self._build(self.root / experiment, experiment)

    def _build(self, database_dir, simulation_id=None, settings=None):
        settings = settings or self.settings
        return create_manager(
            execution=self.manager.execution,
            nodes=self.manager.nodes, database_dir=database_dir, mode=self.manager.mode,
            worker_count=settings.worker_count, task_timeout=settings.task_timeout,
            speed_factor=settings.speed_factor,
            job=settings.job.model_dump(mode="json") if settings.job else None,
            events_root=self.events_root,
            simulation_id=simulation_id or self.manager.simulation_id,
        )

    def get_info(self):
        with self.observation_lock:
            manager = self.manager
            info = {"phase": self.phase, "error": self.error, "run_id": manager.run_id,
                    "simulation_id": manager.simulation_id,
                    "settings": self.settings.model_dump(mode="json"), "mode": manager.mode,
                    "execution": manager.execution,
                    "coordinator_count": len(manager.nodes)}
            chaos = self.chaos
        info["startup"] = manager.get_startup_status()
        info["chaos"] = chaos.get_status() if chaos else {"phase": "idle", "steps": [], "elapsed_seconds": 0}
        info["node_ids"] = list(manager.nodes)
        info["benchmark_running"] = self.benchmark_running
        return info

    def observe(self):
        with self.observation_lock:
            return self.manager

    def dashboard_state(self):
        with self.observation_lock:
            if self.phase == "paused" and self.paused_state is not None:
                return deepcopy(self.paused_state)
            manager = self.manager
        return DashboardGateway(manager).get_state()

    def pause(self, run_id):
        with self.lock:
            self._check_run(run_id)
            if self.phase == "paused":
                return self.get_info()
            if self.phase != "running":
                raise ValueError("Only a running simulation can be paused")
            self._set_phase("pausing")
            try:
                snapshot = DashboardGateway(self.manager).get_state()
                snapshot["snapshot_paused"] = True
                with self.observation_lock:
                    self.paused_state = snapshot
                if self.chaos:
                    self.chaos.pause()
                self.manager.pause()
            except Exception:
                if not self.manager.paused and self.chaos:
                    self.chaos.resume()
                self._set_phase("paused" if self.manager.paused else "running")
                raise
            self._set_phase("paused")
            self.manager.events.record("simulation.paused", "Paused coordinator and worker processes and scheduled chaos. Showing the last snapshot before pause.")
            return self.get_info()

    def resume(self, run_id):
        with self.lock:
            self._check_run(run_id)
            if self.phase == "running":
                return self.get_info()
            if self.phase != "paused":
                raise ValueError("Only a paused simulation can be resumed")
            self.manager.resume()
            if self.chaos:
                self.chaos.resume()
            self._set_phase("running")
            self.manager.events.record("simulation.resumed", "Resumed the same processes. Elapsed real-time deadlines may trigger elections or retries.")
            return self.get_info()

    def _set_phase(self, phase, error=None):
        with self.observation_lock:
            self.phase = phase
            self.error = error

    @contextmanager
    def access(self):
        with self.lock:
            yield self.manager

    def _check_run(self, run_id):
        if self.benchmark_running:
            raise ValueError("A comparison is running. Cancel it or wait before changing the live simulation.")
        if run_id != self.manager.run_id:
            raise ValueError("The simulation changed. Refresh its status before trying again.")

    def _start(self, submit_job=False):
        try:
            self.manager.start()
            if submit_job and self.settings.job and self.manager.mode == "raft":
                self._set_phase("electing")
                self._create_job()
            self._set_phase("running")
        except Exception as error:
            self._cancel_chaos()
            self.manager.stop()
            self._set_phase("failed", str(error))
            raise

    def start_initial(self):
        with self.lock:
            self._set_phase("starting")
            self._start()

    def start_new(self, settings, run_id):
        settings = SimulationSettings.model_validate(settings)
        if settings.job is None:
            raise ValueError("Choose a rendering job for the new simulation")
        with self.lock:
            self._check_run(run_id)
            validate_plan(settings.chaos_plan, self.manager.nodes, settings.worker_count, self.manager.mode)
            experiment = uuid4().hex
            directory = self.root / experiment
            directory.mkdir(parents=True)
            saved = {"experiment": experiment, "settings": settings.model_dump(mode="json")}
            temporary = self.root / "current.tmp"
            temporary.write_text(json.dumps(saved, indent=2), encoding="utf-8")
            self._set_phase("starting")
            self._cancel_chaos()
            self.manager.stop()
            manager = self._build(directory, experiment, settings)
            with self.observation_lock:
                self.settings = settings
                self.manager = manager
                self.chaos = ChaosRunner(self, manager, settings.chaos_plan)
            temporary.replace(self.root / "current.json")
            self._start(submit_job=True)
            self.chaos.start()
            return self.get_info()

    def restart(self, run_id):
        with self.lock:
            self._check_run(run_id)
            self._set_phase("restarting")
            self._cancel_chaos()
            self.manager.stop()
            manager = self._build(self.manager.database_dir)
            with self.observation_lock:
                self.manager = manager
                self.chaos = None
            self._start(submit_job=True)
            return self.get_info()

    def stop(self, run_id=None):
        with self.lock:
            if run_id is not None:
                self._check_run(run_id)
            self._set_phase("stopping")
            self._cancel_chaos()
            self.manager.stop()
            self._set_phase("stopped")
            return self.get_info()

    def _cancel_chaos(self):
        if self.chaos is not None:
            self.chaos.cancel()

    def cancel_chaos(self, run_id):
        # A running action owns self.lock; cancellation only stops pending actions.
        with self.observation_lock:
            self._check_run(run_id)
            self._cancel_chaos()
            return self.get_info()

    def _create_job(self):
        wait_seconds = 30 * self.settings.speed_factor
        deadline = time.monotonic() + wait_seconds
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
                    self._set_phase("creating_job")
                    response = client.post(url + "/jobs", json=self.settings.job.model_dump(mode="json"),
                                           timeout=20 * self.settings.speed_factor)
                    response.raise_for_status()
                    return
                time.sleep(0.1)
        raise RuntimeError(f"No leader was elected within {wait_seconds} seconds. Restart the saved simulation to retry.")
