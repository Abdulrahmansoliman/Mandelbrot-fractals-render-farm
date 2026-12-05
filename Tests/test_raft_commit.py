import asyncio
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from protocols.Raft.node import RaftNode
from Tests.test_raft_node import RecordingTransport


def make_leader(path, logs, count=3, term=3):
    nodes = {f"node_{number}": f"http://127.0.0.1:{8010 + number}" for number in range(1, count + 1)}
    node = RaftNode("node_1", path, nodes, transport=RecordingTransport(path))
    node.storage.save_state(term, "node_1", logs, 0)
    node.recover_crash()
    node.current_role = "Leader"
    node.current_leader = "node_1"
    node.sent_length = {node_id: len(logs) for node_id in nodes if node_id != "node_1"}
    node.acked_length = {node_id: 0 for node_id in nodes}
    node.acked_length["node_1"] = len(logs)
    return node


def test_majority_delivery_and_recovery():
    with TemporaryDirectory() as directory:
        path = Path(directory) / "node.sqlite"
        logs = [{"msg": msg, "term": 3} for msg in ("a", "b", "c")]
        node = make_leader(path, logs)
        try:
            node.acked_length["unknown"] = 3
            node.commit_log_entries()
            assert node.commit_length == 0
            assert node.delivered_messages == []

            node.acked_length["node_2"] = 2
            node.replication_deadline = float("inf")
            node.commit_log_entries()
            assert node.commit_length == 2
            assert node.delivered_messages == ["a", "b"]
            assert node.storage.load_state()[3] == 2
            assert node.replication_deadline == 0
            with patch.object(node.storage, "save_state") as save:
                node.commit_log_entries()
                save.assert_not_called()
            assert node.delivered_messages == ["a", "b"]

            node.acked_length["node_2"] = 3
            node.replication_deadline = float("inf")
            with patch.object(node.storage, "save_state", side_effect=sqlite3.OperationalError("disk failed")):
                try:
                    node.commit_log_entries()
                except sqlite3.OperationalError:
                    pass
                else:
                    raise AssertionError("Delivery must wait for the committed position to be saved")
            assert node.commit_length == 2
            assert node.delivered_messages == ["a", "b"]
            assert node.storage.load_state()[3] == 2
            assert node.replication_deadline == float("inf")

            node.commit_log_entries()
            node.commit_log_entries()
            assert node.commit_length == 3
            assert node.delivered_messages == ["a", "b", "c"]
            assert node.storage.load_state()[2:] == (logs, 3)
        finally:
            node.close()

        recovered = RaftNode("node_1", path, node.nodes)
        try:
            assert recovered.current_role == "Follower"
            assert recovered.commit_length == 3
            assert recovered.delivered_messages == ["a", "b", "c"]
            assert recovered.logs == logs
        finally:
            recovered.close()
    print("Raft majority, ordered delivery, duplicate handling, disk failure and commit recovery tests passed!")


def test_even_cluster_and_roles():
    with TemporaryDirectory() as directory:
        node = make_leader(Path(directory) / "node.sqlite", [{"msg": "a", "term": 3}], count=4)
        try:
            node.acked_length["node_2"] = 1
            node.commit_log_entries()
            assert node.commit_length == 0
            node.acked_length["node_3"] = 1
            for role in ("Follower", "Candidate"):
                node.current_role = role
                node.commit_log_entries()
                assert node.commit_length == 0
                assert node.delivered_messages == []
            node.current_role = "Leader"
            node.commit_log_entries()
            assert node.commit_length == 1
            assert node.delivered_messages == ["a"]
        finally:
            node.close()
    print("Raft requires three of four nodes and only a leader can commit from acknowledgements!")


def test_previous_term_entries():
    with TemporaryDirectory() as directory:
        logs = [
            {"msg": "old-a", "term": 1},
            {"msg": "old-b", "term": 2},
            {"msg": "new-c", "term": 3},
            {"msg": "new-d", "term": 3},
        ]
        node = make_leader(Path(directory) / "node.sqlite", logs)
        try:
            node.acked_length["node_2"] = 2
            node.acked_length["node_3"] = 2
            node.commit_log_entries()
            assert node.commit_length == 0
            assert node.delivered_messages == []

            node.acked_length["node_2"] = 3
            node.commit_log_entries()
            assert node.commit_length == 3
            assert node.delivered_messages == ["old-a", "old-b", "new-c"]

            node.acked_length["node_3"] = 4
            node.commit_log_entries()
            assert node.commit_length == 4
            assert node.delivered_messages == ["old-a", "old-b", "new-c", "new-d"]
        finally:
            node.close()
    print("Raft waits for a current-term quorum before committing older entries in order!")


async def test_broadcast_commit_status():
    with TemporaryDirectory() as directory:
        single = make_leader(Path(directory) / "single.sqlite", [], count=1)
        try:
            result = await single.broadcast_message("alone")
            assert result["committed"] is True
            assert single.commit_length == 1
            assert single.storage.load_state()[3] == 1
            assert single.delivered_messages == ["alone"]
        finally:
            single.close()

        minority = make_leader(Path(directory) / "minority.sqlite", [])
        try:
            result = await minority.broadcast_message("waiting")
            assert result["committed"] is False
            assert minority.commit_length == 0
            assert minority.delivered_messages == []
            await minority.receive_log_response("node_2", 3, 1, True, 0)
            assert minority.commit_length == 1
            assert minority.delivered_messages == ["waiting"]
        finally:
            minority.close()

        replaced = make_leader(Path(directory) / "replaced.sqlite", [])
        try:
            async def change_leader():
                replaced.storage.save_state(4, None, [{"msg": "replacement", "term": 4}], 1)
                replaced.recover_crash()

            with patch.object(replaced, "replicate_to_followers", side_effect=change_leader):
                result = await replaced.broadcast_message("original")
            assert result["committed"] is False
            assert replaced.delivered_messages == ["replacement"]
        finally:
            replaced.close()
    print("Raft broadcast responses distinguish committed entries, pending entries and replaced entries!")


if __name__ == "__main__":
    test_majority_delivery_and_recovery()
    test_even_cluster_and_roles()
    test_previous_term_entries()
    asyncio.run(test_broadcast_commit_status())
