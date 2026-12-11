import json
import subprocess
import time
from threading import RLock


class DockerCLI:
    def run(self, *arguments, timeout=30):
        try:
            result = subprocess.run(["docker", *arguments], capture_output=True, text=True, timeout=timeout)
        except FileNotFoundError as error:
            raise RuntimeError("Docker is not installed or is not on PATH") from error
        except subprocess.TimeoutExpired as error:
            raise RuntimeError("Docker did not respond in time; check Docker Desktop") from error
        if result.returncode:
            raise RuntimeError(result.stderr.strip() or result.stdout.strip() or "Docker command failed")
        return result.stdout.strip()

    def check(self, image):
        if self.run("info", "--format", "{{.OSType}}") != "linux":
            raise RuntimeError("Use Docker's Linux containers engine")
        try:
            self.run("image", "inspect", image)
        except RuntimeError as error:
            raise RuntimeError(f"Build the coordinator image first: docker build -t {image} .") from error


class DockerContainer:
    def __init__(self, docker, container_id):
        self.docker = docker
        self.container_id = container_id
        self._state = None
        self._pid = None
        self._observed = 0
        self.removed = False
        self.lock = RLock()

    def state(self, fresh=False):
        with self.lock:
            if not self.removed and (fresh or self._state is None or time.monotonic() - self._observed > 0.5):
                self._state = json.loads(self.docker.run("inspect", "--format", "{{json .State}}", self.container_id))
                if self._state["Pid"]:
                    self._pid = self._state["Pid"]
                self._observed = time.monotonic()
            return self._state

    @property
    def pid(self):
        self.state()
        return self._pid

    @property
    def exitcode(self):
        state = self.state()
        return None if state["Running"] else state["ExitCode"]

    def is_alive(self):
        return self.state()["Running"]

    def terminate(self):
        state = self.state(fresh=True)
        if state["Running"]:
            if state["Paused"]:
                self.docker.run("unpause", self.container_id)
            self.docker.run("kill", self.container_id)
        self.state(fresh=True)

    def join(self, timeout=15):
        if self.is_alive():
            self.docker.run("wait", self.container_id, timeout=timeout)
        self.state(fresh=True)

    def pause(self):
        state = self.state(fresh=True)
        if state["Running"] and not state["Paused"]:
            self.docker.run("pause", self.container_id)
        return self.state(fresh=True)["Paused"]

    def resume(self):
        if self.state(fresh=True)["Paused"]:
            self.docker.run("unpause", self.container_id)
        self.state(fresh=True)
