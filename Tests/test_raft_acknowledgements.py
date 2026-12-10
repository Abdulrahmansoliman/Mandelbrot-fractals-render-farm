import asyncio
import sqlite3
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from protocols.Raft.node import RaftNode


class RecordingTransport:
    def __init__(self):
        self.messages = []

    def send(self, node_id, message):
        self.messages.append(message)
        return True


def make_node(node_id, directory, logs, leader=False):
    nodes = {"node_1": "http://127.0.0.1:8011", "node_2": "http://127.0.0.1:8012"}
    node = RaftNode(node_id, Path(directory) / f"{node_id}.sqlite", nodes, transport=RecordingTransport())
    node.storage.save_state(5, "node_1", logs, 0)
    node.recover_crash()
    if leader:
        node.current_role = "Leader"
        node.current_leader = node_id
        node.sent_length = {"node_2": len(logs)}
        node.acked_length = {"node_1": len(logs), "node_2": 0}
    return node


async def test_acknowledgements():
    with TemporaryDirectory() as directory:
        logs = [{"msg": index, "term": term} for index, term in enumerate([1, 1, 2, 2, 4, 4])]
        node = make_node("node_1", directory, logs, leader=True)
        try:
            node.acked_length["node_2"] = 2
            await node.receive_log_response("node_2", 4, 6, True, 6)
            await node.receive_log_response("unknown", 99, 6, True, 6)
            await node.receive_log_response("node_1", 99, 6, True, 6)
            await node.receive_log_response("node_2", 5, 0, False, 5, conflict_index=0)
            assert node.sent_length["node_2"] == 6
            assert node.acked_length["node_2"] == 2
            assert node.current_term == 5
            assert node.replication_acks == {}, "Rejected and old-term responses are not successful contact"

            node.replication_deadline = float("inf")
            await node.receive_log_response("node_2", 5, 0, False, 6, conflict_term=2, conflict_index=2)
            assert node.sent_length["node_2"] == 4
            assert node.replication_deadline == 0
            await node.receive_log_response("node_2", 5, 0, False, 6, conflict_index=0)
            assert node.sent_length["node_2"] == 4
            await node.receive_log_response("node_2", 5, 0, False, 4)
            assert node.sent_length["node_2"] == 3
            await node.receive_log_response("node_2", 5, 0, False, 3, conflict_term=3, conflict_index=0)
            assert node.sent_length["node_2"] == 2
            await node.receive_log_response("node_2", 5, 0, False, 2, conflict_index=0)
            assert node.sent_length["node_2"] == 2

            with patch.object(node, "commit_log_entries") as commit:
                await node.receive_log_response("node_2", 5, 6, True, 2)
                assert commit.call_count == 1
                assert node.sent_length["node_2"] == node.acked_length["node_2"] == 6
                assert node.replication_acks["node_2"][0] == 5
                await node.receive_log_response("node_2", 5, 6, True, 2)
                assert commit.call_count == 2
                contact = node.replication_acks.copy()
                await node.receive_log_response("node_2", 5, 3, True, 2)
                await node.receive_log_response("node_2", 5, 99, True, 2)
                await node.receive_log_response("node_2", 5, 0, False, 6, conflict_index=0)
                assert commit.call_count == 2
                assert node.replication_acks == contact
                assert node.sent_length["node_2"] == node.acked_length["node_2"] == 6
            assert node.commit_length == 0
            assert node.delivered_messages == []

            with patch.object(node.storage, "save_state", side_effect=sqlite3.OperationalError("disk failed")):
                try:
                    await node.receive_log_response("node_2", 6, 0, False, 6)
                except sqlite3.OperationalError:
                    pass
                else:
                    raise AssertionError("Higher terms must be persisted before changing role")
            assert node.current_term == 5
            assert node.current_role == "Leader"

            await node.receive_log_response("node_2", 6, 0, False, 6)
            assert node.current_role == "Follower"
            assert node.current_leader is None
            assert node.voted_for is None
            assert node.votes_received == set()
            assert node.election_deadline > time.monotonic()
            assert node.storage.load_state()[:2] == (6, None)
            with patch.object(node, "commit_log_entries") as commit:
                await node.receive_log_response("node_2", 6, 6, True, 6)
                commit.assert_not_called()
            node.recover_crash()
            assert node.current_term == 6 and node.voted_for is None
            assert node.replication_acks == {}, "Contact observations must reset on restart"
        finally:
            node.close()

    print("Raft acknowledgement progress, stale replies, retry bounds and persisted step-down tests passed!")


async def check_catchup(leader_logs, follower_logs, expected_prefixes):
    with TemporaryDirectory() as directory:
        leader = make_node("node_1", directory, leader_logs, leader=True)
        follower = make_node("node_2", directory, follower_logs)
        try:
            prefixes = []
            for _ in range(10):
                await leader.replicate_log("node_2")
                request = leader.transport.messages[-1]
                prefixes.append(request.prefix_length)
                reply = await follower.receive_log_request(
                    request.node_id, request.current_term, request.prefix_length,
                    request.prefix_term, request.leader_commit,
                    request.model_dump(mode="json")["suffix"],
                )
                await leader.receive_log_response(
                    reply.node_id, reply.current_term, reply.ack, reply.success,
                    reply.prefix_length, reply.conflict_term, reply.conflict_index,
                )
                if reply.success:
                    break
            else:
                raise AssertionError("Follower did not catch up")
            assert prefixes == expected_prefixes
            assert follower.logs == leader.logs
            assert follower.storage.load_state()[2] == leader.logs
            assert leader.sent_length["node_2"] == leader.acked_length["node_2"] == len(leader.logs)
            assert leader.commit_length == follower.commit_length == 0
            await leader.replicate_log("node_2")
            assert leader.transport.messages[-1].suffix == []
        finally:
            follower.close()
            leader.close()


async def test_fast_catchup():
    logs = [{"msg": index, "term": 1 if index < 100 else 4} for index in range(1000)]
    await check_catchup(logs, [], [1000, 0])
    await check_catchup(logs, logs[:100], [1000, 100])
    conflicting = logs[:100] + [{"msg": f"old-{index}", "term": 3} for index in range(100, 1000)]
    await check_catchup(logs, conflicting, [1000, 100])
    logs = [{"msg": index, "term": term} for index, term in enumerate([1, 1, 2, 2, 4, 4])]
    conflicting = logs[:4] + [{"msg": "old-c", "term": 2}, {"msg": "old-d", "term": 2}]
    await check_catchup(logs, conflicting, [6, 4])
    await check_catchup([], [], [0])
    print("Raft fast catch-up tests passed: 900 missing or conflicting entries repaired in two requests!")


if __name__ == "__main__":
    asyncio.run(test_acknowledgements())
    asyncio.run(test_fast_catchup())
