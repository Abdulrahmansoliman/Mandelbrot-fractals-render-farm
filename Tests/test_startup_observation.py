import json
from inspect import signature
import time
from concurrent.futures import ThreadPoolExecutor
from itertools import count
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from unittest.mock import Mock, patch

import requests
from pydantic import ValidationError

from cluster.manager import ClusterManager
from cluster.simulation import SimulationManager, SimulationSettings
from Tests.test_cluster_manager import free_addresses
from Tests.test_simulation import dashboard


class FakeProcess:
    ids = count(10000)

    def __init__(self, target, args=(), kwargs=None, name=None, before_start=None):
        self.target = target
        self.args = args
        self.kwargs = kwargs or {}
        self.name = name
        self.pid = next(self.ids)
        self.exitcode = None
        self.alive = False
        self.before_start = before_start

    def start(self):
        if self.before_start:
            self.before_start(self)
        self.alive = True

    def is_alive(self):
        return self.alive

    def terminate(self):
        self.alive = False
        self.exitcode = -15

    def join(self):
        pass


def test_observation_during_startup():
    readiness_entered, release_readiness = Event(), Event()
    worker_entered, release_worker = Event(), Event()
    election_entered, release_election = Event(), Event()

    def wait_ready(manager, node_id):
        if node_id == "node_1":
            readiness_entered.set()
            assert release_readiness.wait(15)
        with manager.observation_lock:
            manager.node_startup[node_id] = {"state": "ready", "started": time.monotonic(), "duration": 0}

    def start_worker(process):
        if process.name == "worker_1":
            worker_entered.set()
            assert release_worker.wait(15)

    def elect(simulation):
        simulation.manager.events.record("election.started", "Election is visible before startup finishes.")
        election_entered.set()
        assert release_election.wait(15)

    response = requests.Response()
    response.status_code = 200
    response._content = json.dumps({"role": "Follower", "term": 0, "job": None}).encode()

    with TemporaryDirectory() as temporary, requests.Session() as client:
        client.trust_env = False
        directory = Path(temporary) / "raft"
        manager = ClusterManager(free_addresses(3), directory, worker_count=2)
        with patch("cluster.manager.Process", FakeProcess), \
             patch("worker.worker_manager.Process", side_effect=lambda **kwargs: FakeProcess(**kwargs, before_start=start_worker)), \
             patch.object(ClusterManager, "_wait_until_ready", wait_ready), \
             patch.object(SimulationManager, "_create_job", elect), \
             patch("dashboard.gateway.DashboardGateway._request", return_value=response):
            with dashboard(manager) as (url, simulation), ThreadPoolExecutor(max_workers=3) as pool:
                original_id = manager.run_id
                payload = {"run_id": original_id, "worker_count": 2, "speed_factor": 6,
                           "task_timeout": 30, "job": {"width": 8, "height": 8, "tile_size": 8}}
                pending = client.get(url + "/dashboard/state", timeout=2).json()["nodes"]
                assert len(pending) == 3 and all(node["startup_state"] == "not_started" for node in pending)
                startup = pool.submit(client.post, url + "/simulation/new", json=payload, timeout=30)
                try:
                    assert readiness_entered.wait(5)
                    current_id = simulation.get_info()["run_id"]
                    assert current_id != original_id

                    def observe(phase):
                        assert not startup.done()
                        assert client.get(url + "/simulation", timeout=2).json()["phase"] == phase
                        events = client.get(url + "/events", timeout=2)
                        assert events.status_code == 200 and events.json()["run_id"] == current_id
                        state = client.get(url + "/dashboard/state", timeout=2)
                        assert state.status_code == 200, state.text
                        assert state.json()["run_id"] == current_id
                        assert len(state.json()["nodes"]) == 3
                        return state.json()

                    state = observe("starting")
                    assert all(node["startup_state"] == "starting" for node in state["nodes"])

                    def protected_access():
                        with simulation.access() as current:
                            return current.run_id

                    access = pool.submit(protected_access)
                    stale = pool.submit(client.post, url + "/simulation/stop", json={"run_id": original_id}, timeout=30)
                    release_readiness.set()
                    assert worker_entered.wait(5)
                    assert observe("starting")["workers"] == {}
                    assert not access.done() and not stale.done()
                    release_worker.set()
                    assert election_entered.wait(5)
                    state = observe("electing")
                    assert len(state["workers"]) == 2
                    assert not access.done() and not stale.done()
                    deadline = time.monotonic() + 2
                    while time.monotonic() < deadline:
                        events = client.get(url + "/events", timeout=2).json()["events"]
                        if any(event["event_type"] == "election.started" for event in events):
                            break
                        time.sleep(0.01)
                    else:
                        raise AssertionError("Election events must be readable before startup completes")
                finally:
                    release_readiness.set()
                    release_worker.set()
                    release_election.set()
                assert startup.result(timeout=5).status_code == 200
                assert access.result(timeout=5) == current_id
                assert stale.result(timeout=5).status_code == 409
                assert simulation.get_info()["phase"] == "running"
                active = simulation.observe()
                configuration = json.loads((active.event_dir / "run.json").read_text())
                assert configuration["speed_factor"] == 6 and configuration["task_timeout"] == 30
                assert all(process.kwargs["speed_factor"] == 6 for process in active.node_processes.values())
                assert all(process.kwargs["task_timeout"] == 30 for process in active.node_processes.values())
                assert all(signature(process.target).bind(*process.args, **process.kwargs).arguments["speed_factor"] == 6
                           for process in active.worker_manager.workers.values())

        restored = SimulationManager(ClusterManager(manager.nodes, directory))
        try:
            assert restored.settings.speed_factor == 6
            assert restored.manager.speed_factor == 6
        finally:
            restored.stop()


def test_speed_validation_and_job_timeout():
    for speed in (1, 3, 6):
        assert SimulationSettings(speed_factor=speed).speed_factor == speed
    try:
        SimulationSettings(speed_factor=2)
    except ValidationError:
        pass
    else:
        raise AssertionError("Unsupported speeds must be rejected")
    with TemporaryDirectory() as temporary:
        manager = ClusterManager(free_addresses(1), Path(temporary), speed_factor=6,
                                 job={"width": 8, "height": 8, "tile_size": 8})
        simulation = SimulationManager(manager)
        client = Mock()
        client.get.return_value.json.return_value = {"role": "Leader", "job": None}
        try:
            with patch("cluster.simulation.requests.Session") as session:
                session.return_value.__enter__.return_value = client
                simulation._create_job()
                assert client.post.call_args.kwargs["timeout"] == 120
            with patch("cluster.simulation.time.monotonic", side_effect=[10, 191]):
                try:
                    simulation._create_job()
                except RuntimeError as error:
                    assert "180 seconds" in str(error)
                else:
                    raise AssertionError("Leader discovery must use the scaled deadline")
        finally:
            simulation.stop()


if __name__ == "__main__":
    test_observation_during_startup()
    test_speed_validation_and_job_timeout()
    print("Startup observations stay live during node readiness, worker startup and election; mutations stay serialized, stale runs are rejected, and speed settings persist.")
