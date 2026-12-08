from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import requests

from cluster.manager import ClusterManager
from protocols.Raft.storage import RaftStorage
from Tests.test_cluster_manager import free_addresses
from Tests.test_raft_cluster import read_history, wait_for_leader, wait_for_status


def test_large_saved_log_startup():
    with TemporaryDirectory() as directory, requests.Session() as client:
        client.trust_env = False
        nodes = free_addresses(3)
        logs = [{"msg": {"type": "SYNC_QUEUE"}, "term": 1} for _ in range(50000)]
        for node_id in nodes:
            storage = RaftStorage(Path(directory) / f"{node_id}.sqlite")
            try:
                storage.save_state(1, None, logs, len(logs))
            finally:
                storage.close()

        manager = ClusterManager(nodes, directory, worker_count=1)
        try:
            with patch.object(manager.worker_manager, "start"):
                manager.start()
            processes = list(manager.node_processes.values())
            leader = wait_for_leader(client, nodes, processes)
            for url in nodes.values():
                for _ in range(3):
                    health = client.get(f"{url}/health", timeout=0.5)
                    assert health.status_code == 200
                    assert health.json() == {"ready": True}
                    assert len(health.content) < 100

                    response = client.get(f"{url}/status", timeout=0.5)
                    response.raise_for_status()
                    status = response.json()
                    assert status["log_length"] == status["commit_length"] == 50000
                    assert status["delivered_count"] == 50000
                    assert "delivered_messages" not in status
                    assert len(response.content) < 5000
                    if status["last_replication"] is not None:
                        assert "suffix" not in status["last_replication"]
                        assert status["last_replication"]["suffix_length"] == 0

            follower_id = next(node_id for node_id in nodes if node_id != leader["node_id"])
            history = read_history(client, nodes[follower_id])
            assert history["delivered_messages"] == [entry["msg"] for entry in logs]
            assert history["last_replication"]["suffix"] == []

            response = client.post(
                f"{nodes[leader['node_id']]}/tasks/request", json={"worker_id": "worker_1"}, timeout=10,
            )
            assert response.status_code == 200, response.text
            assert response.json() == {"task": None, "finished": False, "failed_count": 0}
            for url in nodes.values():
                wait_for_status(client, url, lambda state: state["commit_length"] == 50001, processes)
        finally:
            manager.stop()
            assert all(not process.is_alive() for process in manager.node_processes.values())
    print("Three nodes with 50,000 saved entries started; health/status stayed small and polling still committed through Raft!")


if __name__ == "__main__":
    test_large_saved_log_startup()
