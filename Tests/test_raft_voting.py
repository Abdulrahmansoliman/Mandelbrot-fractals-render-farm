import asyncio
import sqlite3
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from protocols.Raft.node import RaftNode
from protocols.Raft.storage import RaftStorage


class RecordingTransport:
    def __init__(self, database_path):
        self.database_path = database_path
        self.messages = []

    def send(self, candidate_id, message):
        storage = RaftStorage(self.database_path)
        try:
            term, vote, logs, committed = storage.load_state()
            assert term >= message.current_term
            if message.vote_granted and term == message.current_term:
                assert vote == candidate_id
        finally:
            storage.close()
        self.messages.append((candidate_id, message))
        return True


async def test_voting():
    nodes = {name: f"http://127.0.0.1:{port}" for name, port in (
        ("node_1", 8011), ("node_2", 8012), ("node_3", 8013)
    )}
    with TemporaryDirectory() as directory:
        path = Path(directory) / "node.sqlite"
        transport = RecordingTransport(path)
        node = RaftNode("node_1", path, nodes, transport=transport)
        try:
            node.election_deadline = 0
            result = await node.receive_vote_request("node_2", 1, 0, 0)
            assert result.vote_granted
            assert result.node_id == "node_1"
            assert result.model_dump(mode="json")["message_type"] == "RequestVoteResult"
            assert node.voted_for == "node_2"
            assert node.election_deadline > time.monotonic()
            assert (await node.receive_vote_request("node_2", 1, 0, 0)).vote_granted
            deadline = node.election_deadline
            assert not (await node.receive_vote_request("node_3", 1, 0, 0)).vote_granted
            assert not (await node.receive_vote_request("node_3", 0, 0, 0)).vote_granted
            assert node.election_deadline == deadline
        finally:
            node.close()

        node = RaftNode("node_1", path, nodes, transport=transport)
        try:
            assert node.voted_for == "node_2"
            assert not (await node.receive_vote_request("node_3", 1, 0, 0)).vote_granted
            node.logs = [{"msg": "a", "term": 1}, {"msg": "b", "term": 2}]
            node.current_role = "Candidate"
            node.current_leader = "node_3"
            node.votes_received = {"node_1"}
            result = await node.receive_vote_request("node_3", 3, 10, 1)
            assert not result.vote_granted
            assert result.current_term == 3
            assert node.current_role == "Follower"
            assert node.current_leader is None
            assert node.votes_received == set()
            assert node.storage.load_state()[:2] == (3, None)
            assert not (await node.receive_vote_request("node_3", 3, 1, 2)).vote_granted
            assert (await node.receive_vote_request("node_3", 3, 2, 2)).vote_granted
            assert (await node.receive_vote_request("node_2", 4, 1, 3)).vote_granted

            sent = len(transport.messages)
            with patch.object(node.storage, "save_state", side_effect=sqlite3.OperationalError("disk failed")):
                try:
                    await node.receive_vote_request("node_3", 5, 2, 3)
                except sqlite3.OperationalError:
                    pass
                else:
                    raise AssertionError("A failed save must prevent replying")
            assert len(transport.messages) == sent
            assert node.current_term == 4
            assert node.voted_for == "node_2"

            results = await asyncio.gather(
                node.receive_vote_request("node_2", 5, 2, 2),
                node.receive_vote_request("node_3", 5, 2, 2),
            )
            assert sum(result.vote_granted for result in results) == 1
        finally:
            node.close()

    print("Raft vote eligibility, persistence, retry, recovery and competing request tests passed!")


if __name__ == "__main__":
    asyncio.run(test_voting())
