import json
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

import requests

from cluster.docker_manager import DockerClusterManager
from cluster.docker_storage import DockerStorage
from Tests.docker_helpers import temporary_volumes
from Tests.test_cluster_manager import free_addresses
from Tests.test_raft_cluster import wait_for_status


def test_import_and_restart():
    with TemporaryDirectory() as temporary, temporary_volumes(temporary), requests.Session() as client:
        client.trust_env = False
        root = Path(temporary)
        legacy = root / "node_1" / "node.sqlite"
        legacy.parent.mkdir()
        with sqlite3.connect(legacy) as db:
            db.execute("CREATE TABLE raft_state (id INTEGER PRIMARY KEY, current_term INTEGER, voted_for TEXT, logs TEXT, commit_length INTEGER)")
            db.execute("INSERT INTO raft_state VALUES (1, 7, NULL, ?, 1)",
                       (json.dumps([{"term": 7, "msg": {"type": "SYNC_QUEUE"}}]),))
        db.close()
        original = legacy.read_bytes()
        manager = DockerClusterManager(free_addresses(1), root, worker_count=1)
        try:
            manager.start(start_workers=False)
            leader = wait_for_status(client, manager.nodes["node_1"],
                                     lambda s: s["current_role"] == "Leader" and s["current_term"] >= 8,
                                     list(manager.node_processes.values()))
            response = client.post(manager.nodes["node_1"] + "/jobs", json={
                "width": 8, "height": 8, "tile_size": 8, "max_iterations": 10,
            }, timeout=10)
            assert response.status_code == 200, response.text
            before = client.get(manager.nodes["node_1"] + "/status", timeout=10).json()
            assert before["coordinator"]["job"]["width"] == 8
            try:
                DockerStorage(manager.docker, manager.image, root).prepare("node_1")
            except RuntimeError as error:
                assert "already using" in str(error), error
            else:
                raise AssertionError("An active database volume must reject another initializer")
            manager.kill_node("node_1")
            manager.restart_node("node_1")
            restored = client.get(manager.nodes["node_1"] + "/status", timeout=10).json()
            assert restored["current_term"] >= leader["current_term"]
            assert restored["commit_length"] >= before["commit_length"]
            assert restored["coordinator"]["job"] == before["coordinator"]["job"]
            assert legacy.read_bytes() == original
        finally:
            manager.stop()
    print("Docker migration passed: legacy data imported, active volume protected, new committed job survives restart, old file unchanged.")


if __name__ == "__main__":
    test_import_and_restart()
