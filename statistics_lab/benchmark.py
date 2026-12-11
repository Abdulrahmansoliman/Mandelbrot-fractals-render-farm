import json
import socket
import time
from datetime import datetime, timezone
from threading import Event, RLock, Thread
from typing import Literal
from uuid import UUID, uuid4

import requests
from pydantic import BaseModel, ConfigDict, Field, model_validator

from cluster.runtime import create_manager
from cluster.limits import check_small_vm_limits
from coordinator.job import RenderJob
from dashboard.gateway import DashboardGateway
from statistics_lab.audit import lost_entries
from statistics_lab.summary import SimulationSummary
from statistics_lab.scenarios import BenchmarkScenario, PARTITION_SCENARIOS
from statistics_lab.timeline import BenchmarkTimeline
from tile_generator.tile_generator import TileGenerator


class BenchmarkSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    job: RenderJob
    worker_count: int = Field(default=3, ge=1, le=16)
    task_timeout: float = Field(default=10, ge=5, le=120, allow_inf_nan=False)
    scenario: Literal["normal", "worker_crash", "coordinator_crash", "network_delay", "request_loss",
                      "response_loss", "worker_disconnect", "leader_partition", "total_partition"] = "normal"
    delay_ms: int = Field(default=300, ge=1, le=10000)
    loss_percent: float = Field(default=30, gt=0, le=100, allow_inf_nan=False)
    failure_progress: float = Field(default=0.25, ge=0.1, le=0.8, allow_inf_nan=False)
    restart_after: float = Field(default=3, ge=0.5, le=30, allow_inf_nan=False)
    timeout_seconds: float = Field(default=120, ge=10, le=600, allow_inf_nan=False)
    repetitions: int = Field(default=1, ge=1, le=3)

    @model_validator(mode="after")
    def check_host_limits(self):
        check_small_vm_limits(self.worker_count, self.job)
        return self


def addresses(count):
    sockets = [socket.socket() for _ in range(count)]
    try:
        for listener in sockets:
            listener.bind(("127.0.0.1", 0))
        return {f"node_{index + 1}": f"http://127.0.0.1:{listener.getsockname()[1]}"
                for index, listener in enumerate(sockets)}
    finally:
        for listener in sockets:
            listener.close()


class BenchmarkService:
    def __init__(self, simulation):
        self.simulation = simulation
        self.directory = simulation.root.parent / "benchmarks"
        self.directory.mkdir(parents=True, exist_ok=True)
        self.lock = RLock()
        self.cancelled = Event()
        self.active = None
        self.thread = None

    def _save(self):
        path = self.directory / f"{self.active['benchmark_id']}.json"
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(self.active, indent=2), encoding="utf-8")
        temporary.replace(path)

    def list_results(self):
        results = []
        with self.lock:
            for path in self.directory.glob("*.json"):
                if path.is_symlink():
                    continue
                try:
                    result = json.loads(path.read_text(encoding="utf-8"))
                    if result["status"] == "running" and (not self.active or self.active["status"] != "running" or result["benchmark_id"] != self.active["benchmark_id"]):
                        result["status"] = "interrupted"
                    results.append(result)
                except (OSError, ValueError, KeyError):
                    continue
        return sorted(results, key=lambda result: result["created_at"], reverse=True)

    def start(self, settings, run_id):
        with self.simulation.lock, self.lock:
            self.simulation._check_run(run_id)
            if self.simulation.phase not in ("stopped", "failed"):
                raise ValueError("Stop the live simulation first so it does not compete with the benchmark for CPU")
            if self.simulation.benchmark_running:
                raise ValueError("A comparison is already running")
            self.simulation.benchmark_running = True
            self.cancelled.clear()
            self.active = {"benchmark_id": uuid4().hex, "created_at": datetime.now(timezone.utc).isoformat(),
                           "status": "running", "settings": settings.model_dump(mode="json"), "current": "Starting", "runs": []}
            try:
                self._save()
                self.thread = Thread(target=self._run, args=(settings,), name="benchmark", daemon=True)
                self.thread.start()
            except Exception:
                self.simulation.benchmark_running = False
                raise
            return self.active["benchmark_id"]

    def cancel(self, identifier):
        identifier = UUID(identifier).hex
        with self.lock:
            if not self.active or self.active["benchmark_id"] != identifier or self.active["status"] != "running":
                raise ValueError("This comparison is not running")
            self.cancelled.set()

    def close(self):
        self.cancelled.set()
        if self.thread is not None:
            self.thread.join(timeout=45)

    def _run(self, settings):
        try:
            for trial in range(1, settings.repetitions + 1):
                modes = ("single", "raft") if trial % 2 else ("raft", "single")
                for mode in modes:
                    if self.cancelled.is_set():
                        break
                    with self.lock:
                        self.active["current"] = f"Trial {trial}: {mode}"
                        self._save()
                    result = self._trial(mode, trial, settings)
                    with self.lock:
                        self.active["runs"].append(result)
                        self._save()
            with self.lock:
                self.active["status"] = "cancelled" if self.cancelled.is_set() else "finished"
        except Exception as error:
            with self.lock:
                self.active.update(status="failed", error=str(error))
        finally:
            try:
                with self.lock:
                    self.active["current"] = None
                    self._save()
            finally:
                with self.simulation.lock:
                    self.simulation.benchmark_running = False

    def _ready(self, manager, client, settings):
        manager.start(start_workers=False)
        if manager.mode == "single":
            return
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline and not self.cancelled.is_set():
            state = DashboardGateway(manager).get_state()
            if state.get("preview") and state["preview"]["job"] is not None:
                return
            if state["leader_id"]:
                try:
                    response = client.post(manager.nodes[state["leader_id"]] + "/jobs", json=settings.job.model_dump(mode="json"), timeout=5)
                    if response.ok:
                        return
                except requests.RequestException:
                    pass
            self.cancelled.wait(0.1)
        raise RuntimeError("Cancelled or no leader could accept the benchmark job")

    def _audit(self, manager, client, state):
        leader = state["leader_id"] if manager.mode == "single" else (state.get("recovery") or {}).get("leader_id")
        if leader is None:
            return None
        try:
            response = client.get(manager.nodes[leader] + "/dashboard/audit", timeout=5)
            response.raise_for_status()
            audit = response.json()
            return audit if audit["ready"] else None
        except (requests.RequestException, ValueError):
            return None

    def _trial(self, mode, trial, settings):
        if mode == "single" and settings.scenario in PARTITION_SCENARIOS:
            return {"mode": mode, "trial": trial, "status": "not_applicable", "simulation_id": None,
                    "reason": "Coordinator partitions require multiple coordinators. This scenario runs only on Raft."}
        manager = create_manager(addresses(3 if mode == "raft" else 1), self.directory / uuid4().hex,
                                 execution=self.simulation.manager.execution,
                                 mode=mode, worker_count=settings.worker_count, task_timeout=settings.task_timeout,
                                 job=settings.job.model_dump(mode="json"), events_root=self.simulation.events_root)
        total = len(TileGenerator(settings.job.model_dump(mode="json")).generate_tiles())
        result = {"mode": mode, "execution": manager.execution, "trial": trial, "run_id": manager.run_id, "simulation_id": manager.simulation_id,
                  "status": "running", "total_tiles": total, "completion_seconds": None, "tiles_per_second": None,
                  "recovery_seconds": None, "after_restore_seconds": None, "failure_injected": False, "failure_target": None,
                  "missing_results": None, "lost_committed_operations": None, "lost_accepted_results": None,
                  "replicas_caught_up": None, "memory_mb": None, "network_bytes": None}
        baseline = final_audit = None
        missing_after_recovery = set()
        lost_commits = 0
        audit_checked = False
        started = failure_at = completed_at = ended = restored_at = None
        completed_at_restore = set()
        scenario = BenchmarkScenario(manager, settings)
        recovery_audited = False
        completed_before_failure = set()
        final_completed = set()
        try:
            with requests.Session() as client:
                client.trust_env = False
                self._ready(manager, client, settings)
                if self.cancelled.is_set():
                    result["status"] = "cancelled"
                    return result
                gateway = DashboardGateway(manager)
                state = gateway.get_state()
                baseline = self._audit(manager, client, state)
                started = time.monotonic()
                manager.events.record("benchmark.work_started", "Benchmark clock started; releasing workers.")
                manager.worker_manager.start()
                while time.monotonic() - started < settings.timeout_seconds and not self.cancelled.is_set():
                    state = gateway.get_state()
                    preview = state.get("preview")
                    completed = {str(task["task_id"]) for task in preview["tasks"] if task["status"] == "COMPLETED"} if preview else set()
                    final_completed = completed
                    elapsed = time.monotonic() - started
                    if failure_at is None and settings.scenario != "normal" and total * settings.failure_progress <= len(completed) < total:
                        target = scenario.choose_target(state)
                        if target is not None:
                            baseline = self._audit(manager, client, state)
                            if baseline and len(baseline["results"]) == total:
                                continue
                            completed_before_failure = set(baseline["results"]) if baseline else completed
                            failure_at = time.monotonic()
                            scenario.inject(target)
                            result.update(failure_injected=True, failure_target=scenario.target, failure_at_seconds=round(failure_at - started, 3))
                    if failure_at is not None:
                        if result["recovery_seconds"] is None and completed - completed_before_failure:
                            result["recovery_seconds"] = round(time.monotonic() - failure_at, 3)
                            manager.events.record("benchmark.work_resumed", f"Another accepted tile observed {result['recovery_seconds']}s after the failure.")
                        if restored_at is not None and result["after_restore_seconds"] is None and completed - completed_at_restore:
                            result["after_restore_seconds"] = round(time.monotonic() - restored_at, 3)
                            manager.events.record("benchmark.work_after_restore", f"Another accepted tile observed {result['after_restore_seconds']}s after restore/restart.")
                        if not scenario.restored and time.monotonic() - failure_at >= settings.restart_after:
                            scenario.restore()
                            restored_at = time.monotonic()
                            completed_at_restore = completed.copy()
                            result["restored_at_seconds"] = round(restored_at - started, 3)
                            if mode == "single" and settings.scenario == "coordinator_crash":
                                completed_before_failure = set()
                                completed_at_restore = set()
                        if scenario.restored and not recovery_audited:
                            state = gateway.get_state()
                            after = self._audit(manager, client, state)
                            if after:
                                recovery_audited = True
                                if baseline:
                                    audit_checked = True
                                    missing_after_recovery.update(key for key, value in baseline["results"].items() if after["results"].get(key) != value)
                                    lost_commits = max(lost_commits, lost_entries(baseline["committed"], after["committed"]) or 0)
                    if len(completed) == total and completed_at is None:
                        completed_at = elapsed
                    if completed_at is not None and (failure_at is None or scenario.restored):
                        final_audit = self._audit(manager, client, state)
                        if final_audit and len(final_audit["results"]) == total:
                            if mode == "raft":
                                result["replicas_caught_up"] = self._replicas_match(manager, client, final_audit)
                            if mode == "single" or result["replicas_caught_up"]:
                                result["status"] = "completed"
                                break
                    if preview and preview["counts"]["FAILED"] and not preview["counts"]["RUNNING"] and not preview["counts"]["PENDING"]:
                        result["status"] = "tasks_failed"
                        break
                    self.cancelled.wait(0.1)
                else:
                    result["status"] = "cancelled" if self.cancelled.is_set() else "timed_out"
                if final_audit is None:
                    final_audit = self._audit(manager, client, gateway.get_state())
                if baseline and final_audit:
                    audit_checked = True
                    missing_after_recovery.update(key for key, value in baseline["results"].items() if final_audit["results"].get(key) != value)
                    lost_commits = max(lost_commits, lost_entries(baseline["committed"], final_audit["committed"]) or 0)
                result["elapsed_seconds"] = round(time.monotonic() - started, 3)
                result["completed_tiles"] = len(final_audit["results"]) if final_audit else len(final_completed)
                result["missing_results"] = total - len(final_audit["results"]) if final_audit else None
                result["lost_accepted_results"] = len(missing_after_recovery) if audit_checked else None
                result["lost_committed_operations"] = lost_commits if audit_checked and mode == "raft" else None
                result["audited_prefix_length"] = len(baseline["committed"]) if baseline and baseline["committed"] is not None else None
                if result["status"] == "completed":
                    result["completion_seconds"] = round(completed_at, 3)
                    result["tiles_per_second"] = round(total / max(completed_at, 0.001), 3)
                if settings.scenario != "normal" and not result["failure_injected"] and result["status"] == "completed":
                    result["status"] = "scenario_not_reached"
                manager.events.record("benchmark.finished", f"Benchmark {mode}: {result['status']}; {result['completed_tiles']}/{total} tiles.")
        except Exception as error:
            result.update(status="cancelled" if self.cancelled.is_set() else "error", error=str(error))
        finally:
            ended = time.monotonic()
            try:
                scenario.cleanup()
            finally:
                manager.stop()
        try:
            timeline = BenchmarkTimeline(started, ended) if started is not None else None
            summary = SimulationSummary(self.simulation.events_root).read(manager.simulation_id, timeline)
            for key in ("task_retries", "duplicate_computations", "completion_reply_retries", "election_seconds"):
                result[key] = summary[key]
            result["recording_warnings"] = summary["warnings"]
            result["timeline"] = timeline.result() if timeline is not None else None
        except Exception as error:
            result["recording_warnings"] = [str(error)]
        return result

    def _replicas_match(self, manager, client, reference):
        for url in manager.nodes.values():
            try:
                response = client.get(url + "/dashboard/audit", timeout=2)
                response.raise_for_status()
                audit = response.json()
                if audit["results"] != reference["results"] or lost_entries(reference["committed"], audit["committed"]):
                    return False
            except (requests.RequestException, ValueError):
                return False
        return True
