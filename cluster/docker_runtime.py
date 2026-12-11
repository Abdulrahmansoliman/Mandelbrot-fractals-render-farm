import json
import subprocess
import time
from threading import Lock, RLock, Thread


class DockerCLI:
    def run(self, *arguments, timeout=30):
        try:
            result = subprocess.run(["docker", *arguments], capture_output=True, text=True, timeout=timeout)
        except FileNotFoundError as error:
            raise RuntimeError("Docker is not installed or is not on PATH") from error
        except subprocess.TimeoutExpired as error:
            raise RuntimeError("Docker did not respond in time; check the Docker service") from error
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
        self.observation_lock = Lock()
        self._refreshing = False
        self._attempted = 0
        self._error = None

    def state(self, fresh=False, timeout=5):
        with self.lock:
            if not self.removed and (fresh or self._state is None or time.monotonic() - self._observed > 0.5):
                state = json.loads(self.docker.run("inspect", "--format", "{{json .State}}", self.container_id, timeout=timeout))
                with self.observation_lock:
                    self._state = state
                    if state["Pid"]:
                        self._pid = state["Pid"]
                    self._observed = time.monotonic()
                    self._error = None
            return self._state

    def observation(self):
        """Return cached status immediately; at most one refresh runs per container."""
        with self.observation_lock:
            now = time.monotonic()
            if not self.removed and not self._refreshing and now - max(self._observed, self._attempted) >= 2:
                self._refreshing = True
                self._attempted = now
                Thread(target=self._refresh_observation, daemon=True).start()
            state = self._state
            age = now - self._observed if state is not None else None
            stale = not self.removed and (age is None or age > 5 or self._error is not None)
            return {"pid": self._pid, "alive": None if stale or state is None else state["Running"],
                    "exit_code": state["ExitCode"] if state and not stale and not state["Running"] else None,
                    "process_status_age": round(age, 2) if age is not None else None,
                    "process_status_error": self._error or ("Container status is being refreshed" if stale else None)}

    def _refresh_observation(self):
        try:
            self.state(fresh=True, timeout=2)
        except (RuntimeError, ValueError, OSError) as error:
            with self.observation_lock:
                self._error = str(error)
        finally:
            with self.observation_lock:
                self._attempted = time.monotonic()
                self._refreshing = False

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

    def kill(self):
        self.terminate()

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
