import socket
import time
import json
from uuid import uuid4
from datetime import datetime, timezone
from contextlib import ExitStack
from multiprocessing import get_context
from pathlib import Path
from threading import RLock
from urllib.parse import urlsplit

import requests
import uvicorn

from coordinator.job import RenderJob
from coordinator.server import create_app as create_single_app
from protocols.Raft.run import run_node
from protocols.single_coordinator import SingleCoordinator
from worker.worker_manager import WorkerManager
from events import EventRecorder
from events.reader import EventReader
from network.faults import FaultController
from dashboard.recovery import RecoveryMonitor
from cluster.process_pause import ProcessPause

# Local coordinators must not inherit the dashboard's sockets and thread locks.
Process = get_context("spawn").Process


def run_single_node(job, listener, task_timeout, event_dir=None, run_id=None):
    events = EventRecorder("node_1", directory=event_dir, run_id=run_id)
    protocol = SingleCoordinator(job, task_timeout=task_timeout)
    protocol.events = events
    app = create_single_app(protocol)
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning"))
    try:
        events.record("node.started", "Single coordinator started with an in-memory queue.")
        events.record("queue.command_applied", f"Created in-memory job with {len(protocol.queue.tasks)} tasks.",
                      command_type="CREATE_JOB", protocol="single", job=job, replay=False)
        server.run(sockets=[listener])
    finally:
        events.record("node.stopped", "Single coordinator stopped.")
        events.close()


class ClusterManager:
    def __init__(self, nodes, database_dir, worker_count=3, mode="raft", job=None, task_timeout=30, events_root=None,
                 simulation_id=None, speed_factor=1):
        if mode not in ("raft", "single"):
            raise ValueError("Mode must be 'raft' or 'single'")
        if not nodes or (mode == "single" and len(nodes) != 1):
            raise ValueError("Provide node addresses; single mode needs exactly one node")
        if worker_count < 1:
            raise ValueError("Worker count must be at least 1")
        if type(speed_factor) is not int or speed_factor not in (1, 3, 6):
            raise ValueError("Speed factor must be 1, 3 or 6")
        if mode == "single":
            job = RenderJob.model_validate(job).model_dump(mode="json")
        self.mode = mode
        self.execution = "local"
        self.nodes = nodes.copy()
        self.database_dir = Path(database_dir)
        self.job = job
        self.task_timeout = task_timeout
        self.speed_factor = speed_factor
        self.node_processes = {}
        self.node_startup = {}
        self.startup_timeout = 30
        self.running = False
        self.paused = False
        self.process_pause = ProcessPause()
        self.lock = RLock()
        self.observation_lock = RLock()
        self.run_id = uuid4().hex
        self.simulation_id = simulation_id or self.run_id
        root = Path(events_root) if events_root is not None else self.database_dir / "events"
        self.event_dir = root / self.run_id
        self.events = EventRecorder("manager", directory=self.event_dir, run_id=self.run_id)
        self.event_reader = EventReader(self.event_dir, self.run_id)
        self.recovery = RecoveryMonitor(self.events)
        self.network = FaultController(self.event_dir / "network.json", self.nodes,
                                       [f"worker_{index + 1}" for index in range(worker_count)])
        self.network.initialize()
        self.reported_exits = set()

        addresses = list(self.nodes.values())
        if mode == "raft":
            self.worker_manager = WorkerManager(worker_count, addresses, self.event_dir, self.run_id, self.events,
                                                speed_factor=speed_factor, network_path=self.network.path, coordinator_nodes=self.nodes)
        else:
            self.worker_manager = WorkerManager(worker_count, addresses[0], self.event_dir, self.run_id, self.events,
                                                speed_factor=speed_factor, network_path=self.network.path, coordinator_nodes=self.nodes)

    def start(self, start_workers=True):
        with self.lock:
            if self.node_processes:
                raise RuntimeError("This cluster manager has already been started")
            try:
                configuration = {"run_id": self.run_id, "simulation_id": self.simulation_id,
                                 "started_at": datetime.now(timezone.utc).isoformat(),
                                 "mode": self.mode, "execution": self.execution, "nodes": self.nodes,
                                 "worker_count": self.worker_manager.worker_count, "task_timeout": self.task_timeout,
                                 "speed_factor": self.speed_factor, "job": self.job}
                try:
                    self.event_dir.mkdir(parents=True, exist_ok=True)
                    (self.event_dir / "run.json").write_text(json.dumps(configuration, indent=2), encoding="utf-8")
                except OSError as error:
                    self.events.record("recording.error", f"Could not save experiment configuration: {error}", level="WARNING")
                self.events.record("cluster.started", f"Starting {self.mode} cluster; events are saved in {self.event_dir}.",
                                   mode=self.mode, nodes=self.nodes, worker_count=self.worker_manager.worker_count)
                if self.mode == "raft":
                    self.database_dir.mkdir(parents=True, exist_ok=True)
                with ExitStack() as listeners:
                    for node_id in self.nodes:
                        listener = listeners.enter_context(socket.socket())
                        self._spawn_node(node_id, listener)
                    for node_id in self.nodes:
                        self._wait_until_ready(node_id)
                if start_workers:
                    self.worker_manager.start()
                self.running = True
            except BaseException:
                self.stop()
                raise

    def _start_node(self, node_id):
        with socket.socket() as listener:
            self._spawn_node(node_id, listener)
            process = self.node_processes[node_id]
            try:
                self._wait_until_ready(node_id)
            except BaseException:
                if process.is_alive():
                    process.terminate()
                process.join()
                raise

    def _spawn_node(self, node_id, listener):
        address = urlsplit(self.nodes[node_id])
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        else:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((address.hostname, address.port))
        listener.listen()
        if self.mode == "raft":
            process = Process(
                target=run_node,
                args=(node_id, self.database_dir / f"{node_id}.sqlite", self.nodes, listener),
                kwargs={"task_timeout": self.task_timeout, "event_dir": self.event_dir, "run_id": self.run_id,
                        "network_path": self.network.path, "speed_factor": self.speed_factor},
                name=node_id,
            )
        else:
            process = Process(
                target=run_single_node,
                args=(self.job, listener, self.task_timeout * self.speed_factor, self.event_dir, self.run_id),
                name=node_id,
            )
        started = time.monotonic()
        process.start()
        with self.observation_lock:
            self.node_processes[node_id] = process
            self.node_startup[node_id] = {"state": "starting", "started": started}
        self.events.record("process.spawned", f"Started {node_id} (PID {process.pid}); waiting for its HTTP server.",
                           process_id=node_id, process_pid=process.pid, kind="coordinator", url=self.nodes[node_id])

    def get_startup_status(self):
        with self.observation_lock:
            processes = self.node_processes.copy()
            startup = self.node_startup.copy()
        status = {}
        for node_id in self.nodes:
            info = startup.get(node_id)
            if info is None:
                status[node_id] = {"state": "not_started"}
                continue
            observed = self._process_status(processes[node_id])
            state = "stopped" if observed["alive"] is False else info["state"]
            elapsed = info.get("duration", time.monotonic() - info["started"])
            status[node_id] = {"state": state, "elapsed_seconds": round(elapsed, 1)}
        return status

    def _wait_until_ready(self, node_id):
        started = self.node_startup[node_id]["started"]
        deadline = started + self.startup_timeout
        process = self.node_processes[node_id]
        with requests.Session() as client:
            client.trust_env = False
            while True:
                if not process.is_alive():
                    raise RuntimeError(f"{node_id} stopped during startup (exit code {process.exitcode})")
                try:
                    response = client.get(f"{self.nodes[node_id].rstrip('/')}/health", timeout=0.5)
                    if response.status_code == 200:
                        elapsed = time.monotonic() - started
                        with self.observation_lock:
                            self.node_startup[node_id] = {"state": "ready", "started": started, "duration": elapsed}
                        self.events.record("process.ready", f"{node_id} is ready after {elapsed:.1f}s at {self.nodes[node_id]}.",
                                           process_id=node_id, process_pid=process.pid, url=self.nodes[node_id],
                                           duration_ms=round(elapsed * 1000, 1))
                        return
                except requests.RequestException:
                    pass
                if time.monotonic() >= deadline:
                    break
                time.sleep(0.1)
        self.events.record("process.startup_timeout", f"{node_id} did not become ready within {self.startup_timeout}s.",
                           level="WARNING", process_id=node_id, process_pid=process.pid)
        raise RuntimeError(f"{node_id} did not respond to /health within {self.startup_timeout} seconds")

    def _check_running(self):
        if not self.running:
            raise RuntimeError("The cluster manager is not running")
        if self.paused:
            raise RuntimeError("Resume the simulation before changing its processes")

    def pause(self):
        with self.lock:
            self._check_running()
            try:
                self.process_pause.pause([*self.worker_manager.workers.values(), *self.node_processes.values()])
            finally:
                self.paused = bool(self.process_pause.suspended)

    def resume(self):
        with self.lock:
            try:
                self.process_pause.resume()
            finally:
                self.paused = bool(self.process_pause.suspended)

    def kill_node(self, node_id):
        with self.lock:
            self._check_running()
            if node_id not in self.nodes:
                raise ValueError(f"Unknown node: {node_id}")
            process = self.node_processes[node_id]
            if not process.is_alive():
                process.join()
                self._record_exit(node_id, process)
                return False
            self.events.record("process.kill_requested", f"Killing {node_id}.", process_id=node_id, process_pid=process.pid)
            # A chaos kill must stop immediately, not wait for HTTP shutdown.
            process.kill()
            process.join()
            self._record_exit(node_id, process)
            return True

    def restart_node(self, node_id):
        with self.lock:
            self._check_running()
            if node_id not in self.nodes:
                raise ValueError(f"Unknown node: {node_id}")
            process = self.node_processes[node_id]
            if process.is_alive():
                return False
            process.join()
            self._record_exit(node_id, process)
            recovery = "using its saved database" if self.mode == "raft" else "with a new in-memory queue"
            self.events.record("process.restart_requested", f"Restarting {node_id} {recovery}.", process_id=node_id)
            self._start_node(node_id)
            return True

    def kill_worker(self, worker_id):
        with self.lock:
            self._check_running()
            return self.worker_manager.kill(worker_id)

    def restart_worker(self, worker_id):
        with self.lock:
            self._check_running()
            return self.worker_manager.restart(worker_id)

    def _process_status(self, process):
        return {"alive": process.is_alive(), "pid": process.pid, "exit_code": process.exitcode}

    def get_status(self):
        with self.observation_lock:
            processes = self.node_processes.copy()
            startup = self.node_startup.copy()
        nodes = {}
        for node_id in self.nodes:
            process = processes.get(node_id)
            observed = self._process_status(process) if process is not None else {"alive": False, "pid": None, "exit_code": None}
            alive = observed["alive"]
            startup_state = "not_started"
            if process is not None:
                startup_state = "stopped" if alive is False else startup.get(node_id, {}).get("state", "starting")
            if process is not None and alive is False:
                self._record_exit(node_id, process, observed)
            nodes[node_id] = {
                "url": self.nodes[node_id],
                **observed,
                "startup_state": startup_state,
            }
        return {"mode": self.mode, "run_id": self.run_id, "nodes": nodes, "workers": self.worker_manager.get_status()}

    def _record_exit(self, node_id, process, observed=None):
        observed = observed or self._process_status(process)
        with self.observation_lock:
            if observed["pid"] in self.reported_exits:
                return
            self.reported_exits.add(observed["pid"])
        self.events.record("process.exit_observed", f"Observed {node_id} exit with code {observed['exit_code']}.",
                           process_id=node_id, process_pid=observed["pid"], exit_code=observed["exit_code"], kind="coordinator")

    def get_events(self, after=0, limit=100):
        self.get_status()
        return self.event_reader.read(after, limit)

    def stop(self):
        with self.lock:
            self.process_pause.stop()
            self.paused = False
            self.running = False
            self.events.record("cluster.stopping", "Stopping the cluster processes.")
            try:
                self.worker_manager.stop()
            finally:
                for process in self.node_processes.values():
                    if process.is_alive():
                        process.terminate()
                for process in self.node_processes.values():
                    process.join()
                self.get_status()
                self.events.record("cluster.stopped", "Stopped the cluster processes.")
                self.events.close()
