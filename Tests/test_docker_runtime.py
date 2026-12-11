import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from cluster.docker_manager import DockerClusterManager
from cluster.runtime import create_manager
from protocols.Raft.server import create_app
from Tests.test_dlq_retry import ASGIClient
from Tests.test_cluster_manager import free_addresses
from cluster.docker_storage import DockerStorage


class FakeDocker:
    def __init__(self):
        self.calls = []
        self.states = {}
        self.fail_pause = None

    def check(self, image):
        pass

    def run(self, *args, **kwargs):
        self.calls.append(args)
        action = args[0]
        if action == "run":
            if "--detach" not in args:
                return "Database volume ready"
            identifier = f"container-{len(self.states) + 1}"
            self.states[identifier] = {"Running": True, "Paused": False, "Pid": len(self.states) + 100, "ExitCode": 0}
            return identifier
        if action == "inspect":
            return json.dumps(self.states[args[-1]])
        if action == "kill":
            self.states[args[1]].update(Running=False, Paused=False, ExitCode=137, Pid=0)
        if action == "pause":
            if args[1] == self.fail_pause:
                raise RuntimeError("Injected pause failure")
            self.states[args[1]]["Paused"] = True
        if action == "unpause":
            self.states[args[1]]["Paused"] = False
        return ""


class DockerRuntimeTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.nodes = free_addresses(3)
        self.manager = DockerClusterManager(self.nodes, self.root, worker_count=1)
        self.docker = FakeDocker()
        self.manager.docker = self.docker
        self.addCleanup(self.manager.stop)
        self.ready = patch.object(self.manager, "_wait_until_ready")
        self.ready.start()
        self.addCleanup(self.ready.stop)

    def test_isolated_storage_addresses_and_resource_limits(self):
        self.manager.start(start_workers=False)
        launches = [args for args in self.docker.calls if args[0] == "run" and "--detach" in args]
        self.assertEqual(len(launches), 3)
        for node_id, args in zip(self.nodes, launches):
            mounts = [args[index + 1] for index, value in enumerate(args) if value == "--mount"]
            volume = DockerStorage(self.docker, self.manager.image, self.root).volume_name(node_id)
            self.assertIn(f"type=volume,source={volume},target=/data", mounts)
            config = json.loads(args[args.index("--env") + 1].removeprefix("FARM_CONFIG="))
            self.assertEqual(config["client_nodes"], self.nodes)
            self.assertEqual(config["peers"]["node_2"], "http://node_2:8000")
            self.assertEqual(args[args.index("--network-alias") + 1], node_id)
            self.assertTrue(args[args.index("--publish") + 1].startswith("127.0.0.1:"))
            self.assertIn("--memory", args)
            self.assertIn("--cpus", args)
            self.assertNotIn("/var/run/docker.sock", str(args))

    def test_kill_restart_pause_and_stop_preserve_databases(self):
        self.manager.start(start_workers=False)
        database = self.root / "node_1" / "node.sqlite"
        database.write_text("saved", encoding="utf-8")
        original = self.manager.node_processes["node_1"].container_id
        original_pid = self.manager.node_processes["node_1"].pid
        self.assertTrue(self.manager.kill_node("node_1"))
        self.assertEqual(self.manager.node_processes["node_1"].pid, original_pid)
        self.assertFalse(self.manager.kill_node("node_1"))
        self.assertTrue(self.manager.node_processes["node_2"].is_alive())
        self.assertTrue(self.manager.restart_node("node_1"))
        self.assertNotEqual(self.manager.node_processes["node_1"].container_id, original)
        self.assertEqual(database.read_text(encoding="utf-8"), "saved")
        self.manager.pause()
        self.assertTrue(self.manager.paused)
        self.manager.resume()
        self.assertFalse(self.manager.paused)
        self.manager.pause()
        self.manager.stop()
        self.manager.stop()
        self.assertEqual(database.read_text(encoding="utf-8"), "saved")
        self.assertFalse(self.manager.network_created)
        self.assertFalse(any(args[:2] == ("volume", "rm") for args in self.docker.calls))
        self.assertTrue(all(not process.is_alive() for process in self.manager.node_processes.values()))

    def test_failed_pause_rolls_back(self):
        self.manager.start(start_workers=False)
        self.docker.fail_pause = self.manager.node_processes["node_2"].container_id
        with self.assertRaisesRegex(RuntimeError, "pause failure"):
            self.manager.pause()
        self.assertFalse(self.manager.paused)
        self.assertTrue(all(not state["Paused"] for state in self.docker.states.values()))

    def test_restart_can_retry_after_container_creation_fails(self):
        self.manager.start(start_workers=False)
        self.manager.kill_node("node_1")
        old = self.manager.node_processes["node_1"]
        original_run = self.docker.run

        def fail_launch(*args, **kwargs):
            if args[0] == "run" and "--detach" in args:
                raise RuntimeError("Injected container creation failure")
            return original_run(*args, **kwargs)

        with patch.object(self.docker, "run", side_effect=fail_launch):
            with self.assertRaisesRegex(RuntimeError, "creation failure"):
                self.manager.restart_node("node_1")
        self.assertTrue(old.removed)
        self.assertTrue(self.manager.restart_node("node_1"))
        self.assertEqual(self.docker.calls.count(("rm", old.container_id)), 1)

    def test_startup_failure_cleans_owned_containers(self):
        self.manager._wait_until_ready.side_effect = RuntimeError("not ready")
        with self.assertRaisesRegex(RuntimeError, "not ready"):
            self.manager.start(start_workers=False)
        self.assertEqual(self.manager.containers, [])
        self.assertFalse(self.manager.network_created)

    def test_local_factory_is_still_the_default(self):
        manager = create_manager(self.nodes, self.root / "local")
        self.addCleanup(manager.stop)
        self.assertEqual(manager.execution, "local")

    def test_volume_identity_survives_restart_but_isolates_simulations(self):
        first = DockerStorage(self.docker, self.manager.image, self.root)
        second = DockerStorage(self.docker, self.manager.image, self.root)
        other = DockerStorage(self.docker, self.manager.image, self.root / "other")
        self.assertEqual(first.volume_name("node_1"), second.volume_name("node_1"))
        self.assertNotEqual(first.volume_name("node_1"), first.volume_name("node_2"))
        self.assertNotEqual(first.volume_name("node_1"), other.volume_name("node_1"))

    def test_missing_saved_volume_is_not_silently_recreated(self):
        storage = DockerStorage(self.docker, self.manager.image, self.root)
        storage.prepare("node_1")
        self.docker.calls.clear()
        with patch.object(self.docker, "run", side_effect=RuntimeError("volume missing")) as run:
            with self.assertRaisesRegex(RuntimeError, "refusing to replace"):
                storage.prepare("node_1")
            run.assert_called_once_with("volume", "inspect", storage.volume_name("node_1"))


class DockerLeaderHintTests(unittest.IsolatedAsyncioTestCase):
    async def test_workers_receive_host_address_while_raft_uses_container_dns(self):
        peers = {"node_1": "http://node_1:8000", "node_2": "http://node_2:8000"}
        clients = {"node_1": "http://127.0.0.1:8111", "node_2": "http://127.0.0.1:8112"}
        with TemporaryDirectory() as directory:
            app = create_app("node_1", Path(directory) / "node.sqlite", peers,
                             election_timeout=(60, 65), client_nodes=clients)
            async with app.router.lifespan_context(app):
                app.state.node.current_leader = "node_2"
                response = await ASGIClient(app).post("/tasks/request", json={"worker_id": "worker_1"})
                self.assertEqual(response.status_code, 503)
                self.assertEqual(response.json()["detail"]["leader_url"], clients["node_2"])
                self.assertEqual(app.state.node.nodes["node_2"], peers["node_2"])


if __name__ == "__main__":
    unittest.main()
