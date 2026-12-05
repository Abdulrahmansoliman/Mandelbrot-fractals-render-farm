import asyncio
import sqlite3
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from protocols.Raft.node import RaftNode
from protocols.Raft.storage import RaftStorage


class RecordingTransport:
    def __init__(self, path):
        self.path = path
        self.replies = []

    def send(self, leader_id, message):
        storage = RaftStorage(self.path)
        try:
            term, vote, logs, committed = storage.load_state()
            assert term >= message.current_term
            if message.success:
                assert len(logs) >= message.ack
        finally:
            storage.close()
        self.replies.append((leader_id, message))
        return True


async def test_follower():
    nodes = {"node_1": "http://127.0.0.1:8011", "node_2": "http://127.0.0.1:8012"}
    with TemporaryDirectory() as directory:
        path = Path(directory) / "node.sqlite"
        transport = RecordingTransport(path)
        node = RaftNode("node_2", path, nodes, transport=transport)
        try:
            node.current_role = "Candidate"
            node.votes_received = {"node_2"}
            node.election_deadline = 0
            reply = await node.receive_log_request("node_1", 2, 0, 0, 0, [])
            assert reply.success and reply.ack == 0
            assert reply.current_term == 2
            assert node.current_role == "Follower"
            assert node.current_leader == "node_1"
            assert node.votes_received == set()
            assert node.election_deadline > time.monotonic()
            assert node.storage.load_state()[:2] == (2, None)

            node.logs = [{"msg": "a", "term": 1}, {"msg": "b", "term": 2}]
            node.voted_for = "node_2"
            node.storage.save_state(2, "node_2", node.logs, 0)
            node.current_role = "Candidate"
            reply = await node.receive_log_request("node_1", 2, 2, 2, 0, [])
            assert reply.success and reply.ack == 2
            assert node.current_role == "Follower"
            assert node.voted_for == "node_2"

            reply = await node.receive_log_request("node_1", 2, 3, 2, 0, [])
            assert not reply.success and reply.ack == 0
            reply = await node.receive_log_request("node_1", 2, 2, 1, 0, [])
            assert not reply.success and reply.ack == 0
            reply = await node.receive_log_request("node_1", 3, 3, 2, 0, [])
            assert not reply.success
            assert node.storage.load_state()[:2] == (3, None)

            deadline = node.election_deadline
            reply = await node.receive_log_request("node_1", 2, 0, 0, 0, [])
            assert not reply.success and reply.current_term == 3
            assert node.election_deadline == deadline

            sent = len(transport.replies)
            with patch.object(node.storage, "save_state", side_effect=sqlite3.OperationalError("disk failed")):
                try:
                    await node.receive_log_request("node_1", 4, 0, 0, 0, [])
                except sqlite3.OperationalError:
                    pass
                else:
                    raise AssertionError("A failed term save must prevent replying")
            assert node.current_term == 3
            assert len(transport.replies) == sent

            suffix = [{"msg": "new", "term": 3}]
            with patch.object(node.storage, "save_state", side_effect=sqlite3.OperationalError("disk failed")):
                try:
                    await node.receive_log_request("node_1", 3, 2, 2, 1, suffix)
                except sqlite3.OperationalError:
                    pass
                else:
                    raise AssertionError("A failed log save must prevent replying and delivery")
            assert len(transport.replies) == sent
            assert len(node.logs) == 2
            assert node.commit_length == 0
            assert node.delivered_messages == []

            reply = await node.receive_log_request("node_1", 3, 2, 2, 0, suffix)
            assert reply.success and reply.ack == 3
            assert node.logs[-1] == suffix[0]
            assert node.delivered_messages == []

            for _ in range(2):
                reply = await node.receive_log_request("node_1", 3, 3, 3, 1, [])
                assert reply.success and reply.ack == 3
                assert node.commit_length == 1
                assert node.delivered_messages == ["a"]
            assert node.storage.load_state()[2:] == (node.logs, 1)
        finally:
            node.close()

        recovered = RaftNode("node_2", path, nodes, transport=transport)
        try:
            assert recovered.current_term == 3
            assert recovered.voted_for is None
            assert len(recovered.logs) == 3
            assert recovered.commit_length == 1
            assert recovered.delivered_messages == ["a"]
        finally:
            recovered.close()

    print("Raft follower term, prefix, persistence, delivery and recovery tests passed!")


def test_log_updates():
    nodes = {"node_1": "http://127.0.0.1:8011", "node_2": "http://127.0.0.1:8012"}
    with TemporaryDirectory() as directory:
        path = Path(directory) / "node.sqlite"
        node = RaftNode("node_2", path, nodes)
        try:
            first = {"msg": "a", "term": 1}
            second = {"msg": "b", "term": 2}
            old_tail = [
                {"msg": "old_c", "term": 2},
                {"msg": "old_d", "term": 3},
                {"msg": "old_e", "term": 3},
            ]
            node.append_entries(0, 0, [first, second, old_tail[0]])
            assert node.logs == [first, second, old_tail[0]]
            assert node.delivered_messages == []

            for _ in range(2):
                node.append_entries(1, 2, [second] + old_tail)
                assert node.logs == [first, second] + old_tail
                assert node.commit_length == 2
                assert node.delivered_messages == ["a", "b"]

            new_tail = [{"msg": "c", "term": 4}, {"msg": "d", "term": 4}]
            node.append_entries(1, 2, [second] + new_tail)
            expected = [first, second] + new_tail
            assert node.logs == expected
            assert node.delivered_messages == ["a", "b"]

            node.append_entries(2, 99, [])
            assert node.logs == expected
            assert node.commit_length == 2
            node.append_entries(1, 1, [second])
            assert node.logs == expected
            assert node.commit_length == 2

            with patch.object(node.storage, "save_state", side_effect=sqlite3.OperationalError("disk failed")):
                try:
                    node.append_entries(4, 4, [])
                except sqlite3.OperationalError:
                    pass
                else:
                    raise AssertionError("Commit position and delivery must wait for persistence")
            assert node.commit_length == 2
            assert node.delivered_messages == ["a", "b"]

            node.append_entries(2, 99, new_tail)
            assert node.commit_length == 4
            assert node.delivered_messages == ["a", "b", "c", "d"]
            node.append_entries(4, 4, [])
            assert node.delivered_messages == ["a", "b", "c", "d"]

            try:
                node.append_entries(2, 4, [{"msg": "conflict", "term": 5}])
            except ValueError:
                pass
            else:
                raise AssertionError("Committed entries must not be replaced")
            assert node.logs == expected
            assert node.storage.load_state()[2:] == (expected, 4)

            node.recover_crash()
            assert node.logs == expected
            assert node.commit_length == 4
            assert node.delivered_messages == ["a", "b", "c", "d"]
        finally:
            node.close()

    print("Raft log overlap, conflicts, duplicates, commit bounds and ordered delivery tests passed!")


if __name__ == "__main__":
    asyncio.run(test_follower())
    test_log_updates()
