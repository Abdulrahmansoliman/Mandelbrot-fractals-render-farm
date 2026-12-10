import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from network.client import FaultyHttpClient, NetworkFault
from network.faults import FaultController


def expect_fault(call, delivery):
    try:
        call()
    except NetworkFault as error:
        assert error.delivery == delivery
    else:
        raise AssertionError("Expected an injected failure")


def test_network_impairments():
    with TemporaryDirectory() as temporary:
        nodes = ["node_1", "node_2", "node_3"]
        rules = FaultController(Path(temporary) / "network.json", nodes, ["worker_1"])
        rules.initialize()
        reader = FaultController(rules.path, nodes)
        events = Mock()
        http = Mock()
        network = FaultyHttpClient(reader, events)

        def send(source="node_1", target="node_2", **kwargs):
            return network.post(http, "http://test", source, target, **kwargs)

        rules.configure("node_1", "node_2", request_loss_percent=100)
        expect_fault(send, "not_sent")
        http.post.assert_not_called()
        send("node_2", "node_3")
        http.reset_mock()
        send(fields={"message_type": "AppendEntriesResult"})
        http.post.assert_called_once()
        rules.configure("node_1", "node_2", response_loss_percent=100)
        http.reset_mock()
        expect_fault(send, "uncertain")
        http.post.assert_called_once()
        http.post.return_value.close.assert_called_once()
        http.reset_mock()
        expect_fault(lambda: send(fields={"message_type": "RequestVoteResult"}), "not_sent")
        http.post.assert_not_called()

        rules.configure("node_1", "node_2", request_loss_percent=20)
        with patch("network.client.random.random", side_effect=[0.199, 0.20]):
            expect_fault(send, "not_sent")
            send()
        rules.configure("worker_1", "all", blocked=True)
        state = reader.get_status()
        assert len(state["blocked_links"]) == 3
        assert state["isolated_nodes"] == [] and not state["total_partition"]
        for node in nodes:
            expect_fault(lambda: send("worker_1", node), "not_sent")
            expect_fault(lambda: network.check("worker_1", node, phase="receive"), "not_processed")
        send("node_2", "node_3")
        rules.restore()
        assert not reader.get_status()["active"]
        for node in nodes:
            send("worker_1", node)

        rules.configure("node_1", "node_2", delay_ms=30)
        started = time.monotonic()
        send(timeout=1)
        assert time.monotonic() - started >= 0.055, "Delay must affect both request and HTTP reply"
        rules.configure("node_1", "node_2", delay_ms=1000)
        http.reset_mock()
        started = time.monotonic()
        expect_fault(lambda: send(timeout=0.03), "not_sent")
        assert time.monotonic() - started < 0.5
        http.post.assert_not_called()
        with ThreadPoolExecutor() as pool:
            future = pool.submit(send, timeout=3)
            time.sleep(0.1)
            rules.restore()
            future.result(timeout=0.5)

        rules.configure("node_2", "all", delay_ms=20, response_loss_percent=5)
        assert len(reader.get_status()["link_faults"]) == 2
        revision = reader.get_status()["revision"]
        for values in ({"delay_ms": -1}, {"delay_ms": 1.5}, {"request_loss_percent": float("nan")},
                       {"response_loss_percent": 101}, {"source": "unknown"}, {"target": "worker_1"}):
            try:
                rules.configure(**({"source": "node_1", "target": "node_2"} | values))
                raise AssertionError("Invalid rule accepted")
            except ValueError:
                assert reader.get_status()["revision"] == revision
        kinds = {call.args[0] for call in events.record.call_args_list}
        assert {"network.message_blocked", "network.message_dropped", "network.message_delayed"} <= kinds
        rules.restore()
        assert reader.get_status()["link_faults"] == []

        rules.configure("node_1", "all", request_loss_percent=34, response_loss_percent=23)
        rules.block_link("node_1", "node_2")
        rules.configure("worker_1", "all", blocked=True)
        before = reader.get_status()
        rules.configure("node_2", "node_1")
        after = reader.get_status()
        assert after["link_faults"] == [rule for rule in before["link_faults"] if rule["target"] != "node_2"]
        assert after["blocked_links"] == [link for link in before["blocked_links"]
                                          if link != {"source": "node_1", "target": "node_2"}]
        for source, target in [("node_1", "node_2"), ("node_2", "node_1")]:
            send(source, target)
        expect_fault(lambda: send("worker_1", "node_1"), "not_sent")
        rules.configure("worker_1", "node_1")
        send("worker_1", "node_1")
        expect_fault(lambda: send("worker_1", "node_2"), "not_sent")
        assert reader.link_policy("node_1", "node_3")["request_loss_percent"] == 34

        rules.partition_all()
        rules.configure("node_1", "node_2")
        assert not reader.get_status()["total_partition"]
        assert reader.get_status()["isolated_nodes"] == ["node_3"]
        assert reader.blocked_revision("node_1", "node_3") is not None
        assert reader.blocked_revision("node_2", "node_3") is not None
    print("Fault checks passed: loss phases, Raft acknowledgements, random thresholds, worker blocks, real delays, timeout bounds and restoration.")


if __name__ == "__main__":
    test_network_impairments()
