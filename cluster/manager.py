import socket
import time
from multiprocessing import Process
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


def run_single_node(job, listener, task_timeout):
    protocol = SingleCoordinator(job, task_timeout=task_timeout)
    app = create_single_app(protocol)
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning"))
    server.run(sockets=[listener])


class ClusterManager:
    def __init__(self, nodes, database_dir, worker_count=3, mode="raft", job=None, task_timeout=30):
        if mode not in ("raft", "single"):
            raise ValueError("Mode must be 'raft' or 'single'")
        if not nodes or (mode == "single" and len(nodes) != 1):
            raise ValueError("Provide node addresses; single mode needs exactly one node")
        self.mode = mode
        self.nodes = nodes.copy()
        self.database_dir = Path(database_dir)
        self.job = job
        self.task_timeout = task_timeout
        self.node_processes = {}
        self.running = False
        self.lock = RLock()

        addresses = list(self.nodes.values())
        if mode == "raft":
            self.worker_manager = WorkerManager(worker_count, addresses)
        else:
            self.job = RenderJob.model_validate(job).model_dump(mode="json")
            self.worker_manager = WorkerManager(worker_count, addresses[0])

    def start(self):
        with self.lock:
            if self.node_processes:
                raise RuntimeError("This cluster manager has already been started")
            try:
                if self.mode == "raft":
                    self.database_dir.mkdir(parents=True, exist_ok=True)
                for node_id in self.nodes:
                    self._start_node(node_id)
                self.worker_manager.start()
                self.running = True
            except BaseException:
                self.stop()
                raise

    def _start_node(self, node_id):
        address = urlsplit(self.nodes[node_id])
        with socket.socket() as listener:
            if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
                listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            listener.bind((address.hostname, address.port))
            listener.listen()
            if self.mode == "raft":
                process = Process(
                    target=run_node,
                    args=(node_id, self.database_dir / f"{node_id}.sqlite", self.nodes, listener),
                    kwargs={"task_timeout": self.task_timeout},
                    name=node_id,
                )
            else:
                process = Process(
                    target=run_single_node,
                    args=(self.job, listener, self.task_timeout),
                    name=node_id,
                )
            process.start()
            self.node_processes[node_id] = process
            try:
                self._wait_until_ready(node_id)
            except BaseException:
                if process.is_alive():
                    process.terminate()
                process.join()
                raise
        print(f"Started {node_id} at {self.nodes[node_id]} (PID {process.pid})", flush=True)

    def _wait_until_ready(self, node_id):
        deadline = time.monotonic() + 15
        process = self.node_processes[node_id]
        with requests.Session() as client:
            client.trust_env = False
            while time.monotonic() < deadline:
                if not process.is_alive():
                    raise RuntimeError(f"{node_id} stopped during startup (exit code {process.exitcode})")
                try:
                    response = client.get(f"{self.nodes[node_id].rstrip('/')}/health", timeout=0.5)
                    if response.status_code == 200:
                        return
                except requests.RequestException:
                    pass
                time.sleep(0.1)
        raise RuntimeError(f"{node_id} did not respond to /health within 15 seconds")

    def _check_running(self):
        if not self.running:
            raise RuntimeError("The cluster manager is not running")

    def kill_node(self, node_id):
        with self.lock:
            self._check_running()
            if node_id not in self.nodes:
                raise ValueError(f"Unknown node: {node_id}")
            process = self.node_processes[node_id]
            if not process.is_alive():
                process.join()
                return False
            process.terminate()
            process.join()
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

    def get_status(self):
        with self.lock:
            nodes = {}
            for node_id, process in self.node_processes.items():
                nodes[node_id] = {
                    "url": self.nodes[node_id],
                    "pid": process.pid,
                    "alive": process.is_alive(),
                    "exit_code": process.exitcode,
                }
            return {"mode": self.mode, "nodes": nodes, "workers": self.worker_manager.get_status()}

    def stop(self):
        with self.lock:
            self.running = False
            try:
                self.worker_manager.stop()
            finally:
                for process in self.node_processes.values():
                    if process.is_alive():
                        process.terminate()
                for process in self.node_processes.values():
                    process.join()
