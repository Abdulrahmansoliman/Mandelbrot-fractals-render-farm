import json
import os
import time
from urllib.parse import urlsplit

from cluster.docker_runtime import DockerCLI, DockerContainer
from cluster.docker_storage import DockerStorage
from cluster.manager import ClusterManager


class DockerClusterManager(ClusterManager):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.execution = "docker"
        self.docker = DockerCLI()
        self.image = os.environ.get("FARM_DOCKER_IMAGE", "mandelbrot-coordinator:local")
        self.cpu_limit = os.environ.get("FARM_DOCKER_CPUS", "1")
        self.memory_limit = os.environ.get("FARM_DOCKER_MEMORY", "512m")
        self.container_network = f"render-farm-{self.run_id}"
        self.network_created = False
        self.containers = []
        self.paused_containers = []
        self.startup_timeout = 90
        for address in self.nodes.values():
            parsed = urlsplit(address)
            if parsed.hostname != "127.0.0.1" or not parsed.port:
                raise ValueError("Docker mode requires host coordinator addresses on 127.0.0.1 with explicit ports")

    def start(self, start_workers=True):
        with self.lock:
            if self.node_processes or self.network_created:
                raise RuntimeError("This cluster manager has already been started")
            self.docker.check(self.image)
            self.docker.run("network", "create", "--label", f"render-farm.run={self.run_id}", self.container_network)
            self.network_created = True
            super().start(start_workers=start_workers)

    def _spawn_node(self, node_id, listener):
        old = self.node_processes.get(node_id)
        if old is not None:
            with old.lock:
                if not old.removed:
                    self.docker.run("rm", old.container_id)
                    old.removed = True
                    self.containers.remove(old.container_id)
        port = urlsplit(self.nodes[node_id]).port
        # Docker binds the published port. A separate probe can reject a valid
        # Linux restart while old connections are still in TIME_WAIT.
        listener.close()
        volume = DockerStorage(self.docker, self.image, self.database_dir).prepare(node_id)
        events = self.event_dir.resolve()
        events.mkdir(parents=True, exist_ok=True)
        settings = {
            "node_id": node_id, "mode": self.mode, "run_id": self.run_id,
            "peers": {peer: f"http://{peer}:8000" for peer in self.nodes},
            "client_nodes": self.nodes, "task_timeout": self.task_timeout,
            "speed_factor": self.speed_factor, "job": self.job,
        }
        arguments = ["run", "--detach", "--init", "--name", f"{self.container_network}-{node_id}",
                     "--label", f"render-farm.run={self.run_id}",
                     "--network", self.container_network, "--network-alias", node_id,
                     "--publish", f"127.0.0.1:{port}:8000", "--restart", "no",
                     "--cpus", self.cpu_limit, "--memory", self.memory_limit, "--pids-limit", "128",
                     "--read-only", "--tmpfs", "/tmp", "--cap-drop", "ALL",
                     "--security-opt", "no-new-privileges",
                     "--log-opt", "max-size=10m", "--log-opt", "max-file=2",
                     "--mount", f"type=volume,source={volume},target=/data",
                     "--mount", f"type=bind,source={events},target=/events",
                     "--env", f"FARM_CONFIG={json.dumps(settings)}"]
        if hasattr(os, "getuid"):
            arguments += ["--user", f"{os.getuid()}:{os.getgid()}"]
        started = time.monotonic()
        container_id = self.docker.run(*arguments, self.image, timeout=60)
        self.containers.append(container_id)
        process = DockerContainer(self.docker, container_id)
        with self.observation_lock:
            self.node_processes[node_id] = process
            self.node_startup[node_id] = {"state": "starting", "started": started}
        self.events.record("process.spawned", f"Started {node_id} in container {container_id[:12]}; waiting for HTTP.",
                           process_id=node_id, kind="coordinator", container_id=container_id,
                           url=self.nodes[node_id], execution="docker")

    def pause(self):
        with self.lock:
            self._check_running()
            try:
                self.process_pause.pause(self.worker_manager.workers.values())
                for process in self.node_processes.values():
                    if process.pause():
                        self.paused_containers.append(process)
            except Exception:
                self.resume()
                raise
            finally:
                self.paused = bool(self.paused_containers or self.process_pause.suspended)

    def resume(self):
        with self.lock:
            try:
                for process in list(self.paused_containers):
                    process.resume()
                    self.paused_containers.remove(process)
                self.process_pause.resume()
            finally:
                self.paused = bool(self.paused_containers or self.process_pause.suspended)

    def _process_status(self, process):
        return process.observation()

    def _record_exit(self, node_id, process, observed=None):
        if observed is None:
            state = process.state(fresh=True)
            observed = {"exit_code": state["ExitCode"], "pid": process._pid}
        with self.observation_lock:
            if process.container_id in self.reported_exits:
                return
            self.reported_exits.add(process.container_id)
        self.events.record("process.exit_observed", f"Observed {node_id} container exit with code {observed['exit_code']}.",
                           process_id=node_id, container_id=process.container_id,
                           process_pid=observed["pid"], exit_code=observed["exit_code"], kind="coordinator")

    def stop(self):
        with self.lock:
            super().stop()
            self.paused_containers.clear()
            for container_id in list(self.containers):
                self.docker.run("rm", container_id)
                for process in self.node_processes.values():
                    if process.container_id == container_id:
                        process.removed = True
                self.containers.remove(container_id)
            if self.network_created:
                self.docker.run("network", "rm", self.container_network)
                self.network_created = False

    def get_status(self):
        status = super().get_status()
        status["execution"] = self.execution
        for node_id, process in self.node_processes.copy().items():
            status["nodes"][node_id]["container_id"] = process.container_id
        return status
