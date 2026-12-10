import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock

import requests

from network.client import FaultyHttpClient, NetworkFault
from network.faults import FaultController
from protocols.Raft.message import RequestVoteMessage
from protocols.Raft.transport import RaftTransport


def test_partition_rules_and_delivery():
    with TemporaryDirectory() as temporary:
        path = Path(temporary) / "network.json"
        nodes = {"node_1": "http://one", "node_2": "http://two", "node_3": "http://three"}
        controller = FaultController(path, nodes)
        controller.initialize()
        reader = FaultController(path, nodes)
        events = Mock()
        network = FaultyHttpClient(reader, events)
        client = Mock()
        client.post.return_value = requests.Response()

        pair = controller.block_link("node_2", "node_1")
        assert pair["blocked_links"] == [{"source": "node_1", "target": "node_2"}]
        assert pair["isolated_nodes"] == [] and not pair["total_partition"]
        assert controller.block_link("node_1", "node_2")["revision"] == pair["revision"]
        for source, target in [("node_1", "node_2"), ("node_2", "node_1")]:
            assert reader.blocked_revision(source, target) == pair["revision"]
        for source, target in [("node_1", "node_3"), ("node_3", "node_1"), ("node_2", "node_3"), ("node_3", "node_2")]:
            assert reader.blocked_revision(source, target) is None
        for source, target in [("node_1", "node_1"), ("node_1", "unknown")]:
            try:
                controller.block_link(source, target)
                raise AssertionError("Invalid link was accepted")
            except ValueError:
                assert reader.get_status()["revision"] == pair["revision"]
        combined = controller.isolate("node_3")
        assert combined["total_partition"] and combined["isolated_nodes"] == sorted(nodes)
        assert controller.partition_all()["revision"] == combined["revision"]
        controller.restore()
        total = controller.partition_all()
        assert total["total_partition"] and len(total["blocked_links"]) == 3
        assert controller.partition_all()["revision"] == total["revision"]
        restored = controller.restore()
        assert restored["blocked_links"] == [] and not restored["total_partition"]

        path.write_text(json.dumps({"revision": 9, "isolated_nodes": ["node_1"]}), encoding="utf-8")
        assert len(reader.get_status()["blocked_links"]) == 2
        assert reader.blocked_revision("node_2", "node_1") == 9
        controller.restore()

        result = controller.isolate("node_1")
        assert len(result["blocked_links"]) == 2
        assert controller.isolate("node_1")["revision"] == result["revision"]
        for source, target in [("node_1", "node_2"), ("node_2", "node_1"), ("node_3", "node_1")]:
            try:
                network.post(client, "http://unused", source, target)
                raise AssertionError("Blocked requests must not reach HTTP")
            except NetworkFault as error:
                assert error.delivery == "not_sent"
        client.post.assert_not_called()
        network.post(client, "http://unused", "node_2", "node_3")
        network.post(client, "http://unused", "node_1", "node_1")
        network.post(client, "http://unused", "worker_1", "node_1")
        assert client.post.call_count == 3

        transport = RaftTransport(nodes, events=events)
        transport.network = network
        assert not transport.send("node_2", RequestVoteMessage(node_id="node_1", current_term=2, log_length=0, last_term=0))
        controller.isolate("node_2")
        assert len(reader.get_status()["blocked_links"]) == 3
        controller.restore()
        assert not reader.get_status()["blocked_links"]
        network.post(client, "http://unused", "node_1", "node_2")

        def partition_during_request(*args, **kwargs):
            controller.isolate("node_1")
            return requests.Response()

        client.post.side_effect = partition_during_request
        try:
            network.post(client, "http://unused", "node_1", "node_2")
            raise AssertionError("A reply crossing a new partition must not be accepted")
        except NetworkFault as error:
            assert error.delivery == "uncertain"

        path.write_text("broken JSON", encoding="utf-8")
        client.reset_mock()
        try:
            network.post(client, "http://unused", "node_2", "node_3")
            raise AssertionError("Unreadable rules must not silently restore communication")
        except NetworkFault:
            client.post.assert_not_called()

    print("Network rules passed: selected pairs, total partition, two-way blocking, legacy rules, unaffected links, restoration, in-flight replies, and unreadable rules.")


if __name__ == "__main__":
    test_partition_rules_and_delivery()
