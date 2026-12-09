import json
import socket
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from fastapi import FastAPI
import requests
import uvicorn

from dashboard.history_routes import install_history
from events import EventRecorder
from events.history import EventHistory


@contextmanager
def history_server(app):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        server = uvicorn.Server(uvicorn.Config(app, log_level="error"))
        thread = threading.Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 10
            while not server.started and time.monotonic() < deadline:
                time.sleep(0.05)
            assert server.started
            yield f"http://127.0.0.1:{listener.getsockname()[1]}"
        finally:
            server.should_exit = True
            thread.join(timeout=10)
            assert not thread.is_alive()


def make_run(root, simulation_id):
    run_id = uuid4().hex
    directory = root / run_id
    directory.mkdir()
    (directory / "run.json").write_text(json.dumps({
        "run_id": run_id, "simulation_id": simulation_id, "mode": "raft", "worker_count": 7,
        "started_at": datetime.now(timezone.utc).isoformat(), "job": {"width": 800, "height": 600},
    }), encoding="utf-8")
    return run_id, directory


def event(run_id, index, **fields):
    return {"event_id": f"{run_id}:{index}", "run_id": run_id,
            "timestamp": (datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=index)).isoformat(),
            "event_type": "network.send_started", "node_id": "node_1", "receiver": "node_2",
            "task_id": index % 4, "level": "DEBUG", "message": f"Sending event {index}", **fields}


def test_full_history():
    with TemporaryDirectory() as temporary:
        root = Path(temporary)
        simulation_id, other_id = uuid4().hex, uuid4().hex
        first, directory = make_run(root, simulation_id)
        second, restart = make_run(root, simulation_id)
        other, unrelated = make_run(root, other_id)
        for parity in range(2):
            path = directory / f"node_{parity}-start-000000.jsonl"
            path.write_text("".join(json.dumps(event(first, i)) + "\n" for i in range(parity, 6002, 2)), encoding="utf-8")
        (restart / "worker-start-000000.jsonl").write_text(json.dumps(event(second, 6002, level="INFO",
            event_type="task.completion_confirmed", message="Task accepted", worker_id="worker_7")) + "\n", encoding="utf-8")
        (unrelated / "node-start-000000.jsonl").write_text(json.dumps(event(other, 0)) + "\n", encoding="utf-8")
        app = FastAPI()
        install_history(app, root)
        with history_server(app) as base, requests.Session() as client:
            client.trust_env = False
            simulations = client.get(base + "/dashboard/history", timeout=10).json()["simulations"]
            assert len(simulations) == 2
            selected = next(item for item in simulations if item["simulation_id"] == simulation_id)
            assert len(selected["sessions"]) == 2
            url = f"{base}/dashboard/history/{simulation_id}"
            page = client.get(url + "/events").json()
            assert page["total"] == 6003 and not page["warnings"]
            snapshot = page["snapshot"]
            identifiers = []
            for offset in range(0, 6003, 500):
                response = client.get(url + "/events", params={"snapshot": snapshot, "offset": offset, "limit": 500})
                assert response.status_code == 200
                identifiers.extend(row["event_id"] for row in response.json()["events"])
            assert len(set(identifiers)) == 6003
            assert identifiers[0] == f"{first}:0" and identifiers[-1] == f"{second}:6002"
            assert EventHistory(root).read(simulation_id)["total"] == 6003
            filtered = client.get(url + "/events", params={"kind": "queue", "actor": "worker_7", "search": "accepted"}).json()
            assert filtered["total"] == 1
            assert client.get(url + "/events", params={"actor": "node_2", "task_id": 0}).json()["total"] == 1501
            assert client.get(url + "/events", params={"search": "' OR 1=1 --"}).json()["total"] == 0
            path = restart / "worker-start-000000.jsonl"
            with path.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(event(second, 0)) + "\n")
            assert client.get(url + "/events").json()["total"] == 6004
            assert client.get(url + "/events", params={"snapshot": snapshot}).json()["total"] == 6003
            download = client.get(url + "/export", params={"format": "jsonl", "snapshot": snapshot})
            assert download.status_code == 200 and "attachment" in download.headers["content-disposition"]
            exported = [json.loads(line) for line in download.text.splitlines()]
            assert [row["event_id"] for row in exported] == identifiers
            text = client.get(url + "/export", params={"snapshot": snapshot}).text
            assert "Sending event 0" in text and "Sending event 6001" in text and "Task accepted" in text
            assert client.get(f"{base}/dashboard/history/{uuid4().hex}/events").status_code == 404
            assert client.get(base + "/dashboard/history/not-a-run/export").status_code == 404
            assert client.get(url + "/events?offset=-1").status_code == 422
            assert client.get(url + "/events?limit=501").status_code == 422
            assert client.get(url + "/export?format=html").status_code == 422


def test_recording_limits_and_partial_files():
    with TemporaryDirectory() as temporary:
        root = Path(temporary)
        simulation_id = uuid4().hex
        run_id, directory = make_run(root, simulation_id)
        recorder = EventRecorder("node_1", directory, run_id, console=False, max_bytes=600)
        for index in range(40):
            recorder.record("test.event", f"Event {index}")
        recorder.close()
        assert len(list(directory.glob("*.jsonl"))) > 5
        history = EventHistory(root)
        assert history.read(simulation_id)["total"] == 40
        partial = directory / "other-start-000000.jsonl"
        line = json.dumps(event(run_id, 100)) + "\n"
        partial.write_text(line[:30], encoding="utf-8")
        assert history.read(simulation_id)["total"] == 40
        with partial.open("a", encoding="utf-8") as stream:
            stream.write(line[30:] + "broken JSON\n")
        page = history.read(simulation_id)
        assert page["total"] == 41
        assert "An unreadable event was skipped." in page["warnings"]
        partial.rename(directory / "other-start-000001.jsonl")
        assert "Older log segments are missing." in history.read(simulation_id)["warnings"]


if __name__ == "__main__":
    test_full_history()
    test_recording_limits_and_partial_files()
    print("History passed: more than 6000 events, restart grouping, isolated simulations, stable pages, filters, exports, retention and recording gaps.")
