import asyncio
import sqlite3
import time
from contextlib import suppress
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from protocols.Raft.message import MessageType
from protocols.Raft.node import RaftNode
from protocols.Raft.storage import RaftStorage


class RecordingTransport:
    def __init__(self, database_path):
        self.database_path = database_path
        self.messages = []
        self.replications = []

    def send(self, follower_id, message):
        storage = RaftStorage(self.database_path)
        try:
            term, vote, logs, committed = storage.load_state()
            assert term >= message.current_term
            start = message.prefix_length
            end = start + len(message.suffix)
            assert logs[start:end] == message.model_dump(mode="json")["suffix"]
        finally:
            storage.close()
        self.replications.append((follower_id, message))
        return True

    async def broadcast(self, message):
        storage = RaftStorage(self.database_path)
        try:
            term, vote, logs, committed = storage.load_state()
            assert term == message.current_term
            assert vote == message.node_id
            assert len(logs) == message.log_length
        finally:
            storage.close()
        self.messages.append(message)


async def test_node():
    nodes = {"node_1": "http://127.0.0.1:8011", "node_2": "http://127.0.0.1:8012"}
    with TemporaryDirectory() as directory:
        database_path = Path(directory) / "node_1.sqlite"
        transport = RecordingTransport(database_path)
        node = RaftNode("node_1", database_path, nodes, transport=transport)
        try:
            assert node.current_term == 0
            assert node.voted_for is None
            assert node.logs == []
            assert node.commit_length == 0
            assert node.current_role == "Follower"
            assert node.votes_received == set()
            assert node.sent_length == node.acked_length == {}
            assert 3 <= node.timeout <= 5
            node.current_leader = "node_2"
            node.votes_received = {"node_2", "node_3"}
            node.election_deadline = 0

            first = await node.suspect()
            assert node.current_role == "Candidate"
            assert node.current_leader is None
            assert node.current_term == first.current_term == 1
            assert node.voted_for == "node_1"
            assert node.votes_received == {"node_1"}
            assert first.message_type == MessageType.RequestVote
            assert first.log_length == first.last_term == 0
            assert node.election_deadline > time.monotonic()
            assert first.model_dump(mode="json")["message_type"] == "RequestVote"

            node.current_term = 4
            node.logs = [{"msg": "first", "term": 1}, {"msg": "second", "term": 3}]
            node.commit_length = 1
            node.votes_received.add("node_2")
            second = await node.suspect()
            assert node.current_term == second.current_term == 5
            assert node.votes_received == {"node_1"}
            assert second.log_length == 2
            assert second.last_term == 3
            assert first.current_term == 1
            assert node.commit_length == 1

            with patch.object(node.storage, "save_state", side_effect=sqlite3.OperationalError("disk failed")):
                try:
                    await node.suspect()
                except sqlite3.OperationalError:
                    pass
                else:
                    raise AssertionError("Storage failure must stop the election")
            assert node.current_term == 5
            assert len(transport.messages) == 2
        finally:
            node.close()

        recovered = RaftNode("node_1", database_path, nodes, transport=transport)
        try:
            assert recovered.current_term == 5
            assert recovered.voted_for == "node_1"
            assert recovered.logs == [{"msg": "first", "term": 1}, {"msg": "second", "term": 3}]
            assert recovered.commit_length == 1
            assert recovered.current_role == "Follower"
            assert recovered.current_leader is None
            assert recovered.votes_received == set()
            assert recovered.sent_length == recovered.acked_length == {}
            assert recovered.election_deadline > time.monotonic()
        finally:
            recovered.close()

        timer_path = Path(directory) / "timer.sqlite"
        timer_transport = RecordingTransport(timer_path)
        timer_node = RaftNode("node_1", timer_path, nodes, (0.05, 0.05), timer_transport)
        timer_task = asyncio.create_task(timer_node.run())
        try:
            async def wait_for_elections():
                while len(timer_transport.messages) < 2:
                    await asyncio.sleep(0.01)
            await asyncio.wait_for(wait_for_elections(), timeout=3)
            assert timer_node.current_term >= 2
            assert timer_node.current_role == "Candidate"
            assert timer_node.votes_received == {"node_1"}
        finally:
            timer_task.cancel()
            with suppress(asyncio.CancelledError):
                await timer_task
            timer_node.close()

    print("Raft step 1 state, persistence, recovery and timer tests passed!")


if __name__ == "__main__":
    asyncio.run(test_node())
