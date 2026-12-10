import time
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

import requests
from PIL import Image

from cluster.manager import ClusterManager
from protocols.Raft.storage import RaftStorage
from renderer.mandelbrot import MandelbrotRenderer
from Tests.test_cluster_manager import free_addresses, running_controls, job
from Tests.test_raft_cluster import read_history, wait_for_leader, wait_for_status


def test_partition_recovery():
    with TemporaryDirectory() as temporary, requests.Session() as client:
        client.trust_env = False
        manager = ClusterManager(free_addresses(3), Path(temporary) / "raft", worker_count=1, task_timeout=60)
        with running_controls(manager) as controls:
            nodes = manager.nodes
            processes = list(manager.node_processes.values())
            pids = [process.pid for process in processes]
            manager.kill_worker("worker_1")
            leader = wait_for_leader(client, nodes, processes)
            leader_id = leader["node_id"]
            old_url = nodes[leader_id]
            run = {"run_id": manager.run_id}

            def saved_log(node_id):
                storage = RaftStorage(manager.database_dir / f"{node_id}.sqlite")
                try:
                    return storage.load_state()[2]
                finally:
                    storage.close()

            def control(path, payload, expected=200):
                response = client.post(controls + path, json=payload, timeout=15)
                assert response.status_code == expected, response.text
                return response.json()

            control("/network/isolate", {"run_id": "previous-run", "node_id": leader_id}, 409)
            control("/network/isolate", {**run, "node_id": "unknown"}, 404)
            control("/network/isolate", {**run, "node_id": leader_id, "expected_term": leader["current_term"] + 100}, 409)
            first, second = [node for node in nodes if node != leader_id]
            control("/network/block-link", {**run, "source": first, "target": first}, 422)
            control("/network/block-link", {**run, "source": first, "target": "unknown"}, 404)
            control("/network/block-link", {"run_id": "old", "source": first, "target": second}, 409)
            control("/network/partition-all", {"run_id": "old"}, 409)
            pair = control("/network/block-link", {**run, "source": first, "target": second})
            assert len(pair["blocked_links"]) == 1 and not pair["isolated_nodes"]
            reverse = control("/network/block-link", {**run, "source": second, "target": first})
            assert reverse["revision"] == pair["revision"]
            for sender, receiver in [(first, second), (second, first), (leader_id, first), (leader_id, second)]:
                response = client.post(nodes[receiver] + "/raft/messages", json={
                    "message_type": "RequestVote", "node_id": sender,
                    "current_term": 0, "log_length": 0, "last_term": 0,
                }, timeout=3)
                assert response.status_code == (202 if sender == leader_id else 503), response.text
            assert client.get(old_url + "/jobs/status", timeout=15).status_code == 200
            control("/network/restore", run)
            print("[TEST] Selected pair blocked both ways; the leader's other links still commit", flush=True)
            response = client.post(old_url + "/jobs", json=job, timeout=15)
            assert response.status_code == 200, response.text
            assignment = client.post(old_url + "/tasks/request", json={"worker_id": "test_worker"}, timeout=15).json()
            pixels = MandelbrotRenderer(assignment["job"]).render_tile(assignment["task"])
            completion = {"worker_id": "test_worker", "task_id": assignment["task"]["task_id"],
                          "attempt": assignment["attempt"], "result": pixels}
            response = client.post(old_url + "/tasks/complete", json=completion, timeout=15)
            assert response.json()["accepted"] is True
            saved = read_history(client, old_url)
            committed = saved["commit_length"]
            prefix = saved_log(leader_id)[:committed]
            for url in nodes.values():
                wait_for_status(client, url, lambda status: status["commit_length"] >= committed, processes)

            print(f"[TEST] Isolating leader {leader_id}; all three coordinator processes stay alive", flush=True)
            partition_started = time.monotonic()
            rules = control("/network/isolate", {**run, "node_id": leader_id, "expected_term": leader["current_term"]})
            assert len(rules["blocked_links"]) == 2
            assert client.get(old_url + "/health", timeout=3).status_code == 200
            before = read_history(client, old_url)
            survivor_id = next(node for node in nodes if node != leader_id)
            response = client.post(old_url + "/raft/messages", json={
                "message_type": "RequestVote", "node_id": survivor_id,
                "current_term": before["current_term"] + 100, "log_length": 0, "last_term": 0,
            }, timeout=3)
            assert response.status_code == 503
            assert read_history(client, old_url)["current_term"] == before["current_term"]
            response = client.post(old_url + "/raft/broadcast?forwarded=true", json={"msg": "blocked-forward"},
                                   headers={"X-Raft-Sender": survivor_id}, timeout=3)
            assert response.status_code == 503

            response = client.post(old_url + "/tasks/request", json={"worker_id": "isolated_worker"}, timeout=15)
            assert response.status_code == 503, "An isolated leader must not confirm an assignment"
            assert read_history(client, old_url)["commit_length"] == committed
            survivors = {node: url for node, url in nodes.items() if node != leader_id}
            replacement = wait_for_leader(client, survivors, processes, minimum_term=leader["current_term"] + 1)
            print(f"[TEST] Majority elected {replacement['node_id']} after {time.monotonic() - partition_started:.2f}s (observed)", flush=True)
            control("/workers/worker_1/restart", {})
            new_url = nodes[replacement["node_id"]]
            deadline = time.monotonic() + 40
            while time.monotonic() < deadline:
                snapshot = client.get(new_url + "/dashboard/snapshot", timeout=3).json()
                if snapshot["counts"]["COMPLETED"] == 4:
                    break
                time.sleep(0.1)
            else:
                raise AssertionError("The majority and worker did not finish during the partition")
            assert snapshot["counts"]["FAILED"] == 0
            assert read_history(client, old_url)["commit_length"] == committed
            majority = read_history(client, new_url)
            majority_log = saved_log(replacement["node_id"])
            assert majority_log[:committed] == prefix
            assert all(process.is_alive() for process in processes)
            assert [process.pid for process in processes] == pids
            print("[TEST] Majority completed the image; isolated node confirmed no new work", flush=True)

            control("/network/restore", run)
            healed = wait_for_leader(client, nodes, processes, minimum_term=replacement["current_term"])
            target = majority["commit_length"]
            for url in nodes.values():
                wait_for_status(client, url, lambda state: state["commit_length"] >= target, processes)
                node_id = next(node for node, address in nodes.items() if address == url)
                assert saved_log(node_id)[:target] == majority_log[:target]
                snapshot = client.get(url + "/dashboard/snapshot", timeout=3).json()
                assert snapshot["counts"] == {"PENDING": 0, "RUNNING": 0, "COMPLETED": 4, "FAILED": 0}
                assert all(task["worker_id"] != "isolated_worker" for task in snapshot["tasks"])
            duplicate = client.post(nodes[healed["node_id"]] + "/tasks/complete", json=completion, timeout=15)
            assert duplicate.json() == {"accepted": True, "status": "already_completed"}
            response = client.get(nodes[healed["node_id"]] + "/jobs/image", timeout=15)
            assert response.status_code == 200
            with Image.open(BytesIO(response.content)) as image:
                assert image.size == (job["width"], job["height"])

            follower = next(node for node in nodes if node != healed["node_id"])
            control("/network/isolate", {**run, "node_id": follower})
            assert client.get(nodes[healed["node_id"]] + "/jobs/status", timeout=15).status_code == 200
            total = control("/network/partition-all", run)
            assert total["total_partition"] and total["isolated_nodes"] == sorted(nodes)
            assert control("/network/partition-all", run)["revision"] == total["revision"]
            assert len(client.get(controls + "/network", timeout=3).json()["blocked_links"]) == 3
            assert client.get(nodes[healed["node_id"]] + "/jobs/status", timeout=15).status_code == 503
            restored = control("/network/restore", run)
            assert not restored["total_partition"] and not restored["blocked_links"]
            wait_for_leader(client, nodes, processes)
            print("[TEST] Single-follower isolation and total partition also recovered", flush=True)

        cursor = 0
        kinds = set()
        while True:
            history = manager.event_reader.read(cursor, 500)
            kinds.update(event["event_type"] for event in history["events"])
            cursor = history["next_cursor"]
            if not history["has_more"]:
                break
        assert {"network.partition_created", "network.message_blocked", "network.restored"} <= kinds
    print("Partition recovery passed: live processes, minority refusal, majority progress, committed data preserved, replica catch-up, and final PNG.")


if __name__ == "__main__":
    test_partition_recovery()
