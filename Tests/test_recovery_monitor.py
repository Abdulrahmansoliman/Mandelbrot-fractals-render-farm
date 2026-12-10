from copy import deepcopy
from unittest.mock import Mock, patch

from dashboard.recovery import RecoveryMonitor


def nodes():
    result = []
    for index in range(1, 4):
        result.append({"node_id": f"node_{index}", "alive": True, "reachable": True,
                       "state": {"role": "Leader" if index == 1 else "Follower", "term": 1,
                                 "leader_id": "node_1", "job_id": "1:0", "commit_length": 5,
                                 "applied_length": 5, "heartbeat_interval": 1,
                                 "replication_ack_age": {"node_2": 0.1, "node_3": 0.1} if index == 1 else {},
                                 "counts": {"PENDING": 2, "RUNNING": 1, "COMPLETED": 1, "FAILED": 0}}})
    return result


def test_recovery_monitor():
    events = Mock()
    monitor = RecoveryMonitor(events)
    snapshot = nodes()
    rules = {"revision": 0, "blocked_links": []}
    assert monitor.observe(snapshot, rules, 1)["status"] == "communicating"
    rules["blocked_links"] = [{"source": "node_1", "target": "worker_1"}]
    assert monitor.observe(snapshot, rules, 1)["status"] == "faults_active", "A blocked worker does not remove a Raft vote"
    rules["blocked_links"] = []
    rules["link_faults"] = [{"source": "node_1", "target": "node_2", "delay_ms": 50}]
    assert monitor.observe(snapshot, rules, 1)["status"] == "faults_active"
    rules["link_faults"] = []
    rules["blocked_links"] = [{"source": "node_1", "target": "node_2"},
                              {"source": "node_1", "target": "node_3"}]
    isolated = monitor.observe(snapshot, rules, 1)
    assert isolated["status"] == "waiting_leader"
    assert isolated["leader_id"] is None, "Old ACKs must not count across blocked links"
    rules["blocked_links"].append({"source": "node_2", "target": "node_3"})
    assert monitor.observe(snapshot, rules, 1)["status"] == "waiting_majority"

    before = {"nodes": snapshot, "preview": snapshot[0]["state"]}
    with patch('dashboard.recovery.time.monotonic', return_value=10):
        monitor.restored(2, before)
    rules = {"revision": 2, "blocked_links": []}
    with patch('dashboard.recovery.time.monotonic', return_value=10.05):
        stale = monitor.observe(snapshot, rules, 9.9)
    assert stale["status"] == "waiting_leader"
    assert all(stale["timing"][key] is None for key in monitor.milestones)

    snapshot[0]["state"].update(term=2, commit_length=6, applied_length=6)
    snapshot[1]["state"].update(term=2, commit_length=6, applied_length=6)
    with patch('dashboard.recovery.time.monotonic', return_value=12):
        progress = monitor.observe(snapshot, rules, 11.9)
    assert progress["status"] == "synchronizing"
    assert progress["catching_up"] == ["node_3"]
    assert progress["timing"]["majority_seconds"] == 2
    assert progress["timing"]["commit_seconds"] == 2
    assert progress["timing"]["tile_seconds"] is None, "A SYNC_QUEUE or heartbeat is not a completed tile"
    assert progress["timing"]["catch_up_seconds"] is None
    snapshot[2]["state"].update(term=2, commit_length=6, applied_length=6)
    for node in snapshot:
        node["state"]["counts"]["COMPLETED"] = 2
    with patch('dashboard.recovery.time.monotonic', return_value=14):
        recovered = monitor.observe(snapshot, rules, 13.9)
        monitor.observe(snapshot, rules, 13.9)
    assert recovered["status"] == "recovered"
    assert recovered["timing"]["tile_seconds"] == 4
    assert recovered["timing"]["catch_up_seconds"] == 4
    assert events.record.call_count == 4, "Each milestone is recorded once"
    snapshot[0]["state"]["commit_length"] = 7
    with patch('dashboard.recovery.time.monotonic', return_value=15):
        assert monitor.observe(snapshot, rules, 14.9)["status"] == "recovered", "Ordinary later replication lag should not restart the recovery display"

    changed_job = deepcopy(snapshot)
    changed_job[0]["state"]["job_id"] = 'another-job'
    with patch('dashboard.recovery.time.monotonic', return_value=20):
        monitor.restored(3, before)
    rules["revision"] = 3
    with patch('dashboard.recovery.time.monotonic', return_value=22):
        state = monitor.observe(changed_job, rules, 21)
    assert state["timing"]["tile_seconds"] is None
    rules["revision"] = 4
    assert monitor.observe(snapshot, rules, 23)["timing"] is None, "New network changes must not reuse old recovery metrics"
    snapshot[1]["alive"] = snapshot[1]["reachable"] = False
    snapshot[2]["alive"] = snapshot[2]["reachable"] = False
    assert monitor.observe(snapshot, rules, 23)["status"] == "waiting_majority"
    print('Recovery monitoring rejects stale ACKs, separates commit and tile progress, and resets measurements.')


if __name__ == '__main__':
    test_recovery_monitor()
