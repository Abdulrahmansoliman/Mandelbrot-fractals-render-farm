import time
from tempfile import TemporaryDirectory

import requests

from cluster.manager import ClusterManager
from Tests.test_cluster_manager import free_addresses, job, post_control, running_controls
from Tests.test_raft_cluster import wait_for_leader, wait_for_status


def collect_events(client, controls):
    cursor = 0
    events = []
    for _ in range(100):
        response = client.get(f"{controls}/events", params={"after": cursor, "limit": 100}, timeout=3)
        response.raise_for_status()
        page = response.json()
        assert not page["gap"], page
        events.extend(page["events"])
        cursor = page["next_cursor"]
        if not page["has_more"]:
            return events, cursor
    raise AssertionError("Event collection did not catch up")


def test_live_events():
    with TemporaryDirectory() as directory, requests.Session() as client:
        client.trust_env = False
        nodes = free_addresses(3)
        manager = ClusterManager(nodes, directory, worker_count=1, task_timeout=60)
        with running_controls(manager) as controls:
            post_control(client, controls, "/workers/worker_1/kill")
            leader = wait_for_leader(client, nodes, list(manager.node_processes.values()))
            old_id = leader["node_id"]
            response = client.post(f"{nodes[old_id]}/jobs", json=job, timeout=10)
            assert response.status_code == 200, response.text
            for url in nodes.values():
                wait_for_status(client, url, lambda state: state["coordinator"]["job"] == job,
                                list(manager.node_processes.values()))

            post_control(client, controls, f"/nodes/{old_id}/kill")
            survivors = {node: url for node, url in nodes.items() if node != old_id}
            replacement = wait_for_leader(client, survivors,
                                          [manager.node_processes[node] for node in survivors],
                                          minimum_term=leader["current_term"] + 1)
            post_control(client, controls, f"/nodes/{old_id}/restart")
            post_control(client, controls, "/workers/worker_1/restart")
            for url in nodes.values():
                wait_for_status(client, url,
                                lambda state: state["coordinator"]["tasks"]["COMPLETED"]["count"] == 4,
                                list(manager.node_processes.values()))

            post_control(client, controls, f"/nodes/{old_id}/kill")
            post_control(client, controls, f"/nodes/{old_id}/restart")
            wait_for_status(client, nodes[old_id],
                            lambda state: state["coordinator"]["tasks"]["COMPLETED"]["count"] == 4,
                            list(manager.node_processes.values()))
            manager.worker_manager.workers["worker_1"].join(timeout=10)
            assert not manager.worker_manager.workers["worker_1"].is_alive()
            time.sleep(0.2)
            events, cursor = collect_events(client, controls)

            assert len({event["event_id"] for event in events}) == len(events)
            assert all(event["run_id"] == manager.run_id for event in events)
            assert all("result" not in event and "suffix" not in event for event in events)
            types = {event["event_type"] for event in events}
            assert {"raft.leader_elected", "raft.log_saved", "raft.entries_committed", "queue.command_applied",
                    "process.kill_requested", "process.exit_observed", "process.restart_requested",
                    "task.render_finished", "task.completion_confirmed", "job.finished"} <= types

            sent = {event["message_id"]: event for event in events if event["event_type"] == "network.send_started"}
            received = [event for event in events if event["event_type"] == "network.message_received"]
            paired = [event for event in received if event["message_id"] in sent]
            assert any(event.get("message_type") == "AppendEntries" for event in paired)
            assert any(event.get("message_type") == "TaskCompletion" for event in paired)
            assert any(event.get("message_type") == "AppendEntriesResult" and event.get("reply_to") in sent
                       for event in paired)

            applied = [event for event in events if event["event_type"] == "queue.command_applied"
                       and event.get("command_type") == "COMPLETE_TASK" and not event["replay"]
                       and event["node_id"] == replacement["node_id"]]
            assert {event["task_id"] for event in applied} == {0, 1, 2, 3}
            assert len(applied) == 4
            for application in applied:
                index = application["log_index"]
                same_process = [event for event in events if event["start_id"] == application["start_id"]]
                saved = next(event for event in same_process if event["event_type"] == "raft.log_saved"
                             and event["log_start"] <= index < event["log_end"])
                committed = next(event for event in same_process if event["event_type"] == "raft.entries_committed"
                                 and event["log_start"] <= index < event["log_end"])
                assert saved["sequence"] < committed["sequence"] < application["sequence"]
            restored = [event for event in events if event["event_type"] == "queue.command_applied"
                        and event["node_id"] == old_id and event.get("command_type") == "COMPLETE_TASK" and event["replay"]]
            assert len(restored) == 4
            starts = {event["start_id"] for event in events if event["node_id"] == old_id}
            assert len(starts) == 3

            leader_url = nodes[replacement["node_id"]]
            before = client.get(f"{leader_url}/status", timeout=3).json()["log_length"]
            for _ in range(5):
                page = client.get(f"{controls}/events", params={"after": cursor}, timeout=3).json()
                assert all(event["cursor"] > cursor for event in page["events"])
                cursor = page["next_cursor"]
            after = client.get(f"{leader_url}/status", timeout=3).json()["log_length"]
            assert after == before, "Reading events must not append Raft commands"
            assert client.get(f"{controls}/events?limit=501", timeout=3).status_code == 422
        assert not manager.events.thread.is_alive()
    print("Live events matched sends to receipts and ACKs, recorded failover, preserved commit/apply order, and identified replay!")


if __name__ == "__main__":
    test_live_events()
