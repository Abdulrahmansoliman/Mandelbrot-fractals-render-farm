import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from dashboard.observer import snapshot
from protocols.Raft.server import create_app
from protocols.Raft.storage import RaftStorage
from statistics_lab.events import EventStatistics


async def test_queue_restoration():
    with TemporaryDirectory() as directory:
        root = Path(directory)
        database = root / "node.sqlite"
        job = {"width": 4, "height": 2, "tile_size": 2, "max_iterations": 10}
        commands = [
            {"type": "CREATE_JOB", "job": job},
            {"type": "ASSIGN_TASK", "task_id": 0, "worker_id": "worker_1", "attempt": 1, "deadline": 100},
            {"type": "COMPLETE_TASK", "task_id": 0, "worker_id": "worker_1", "attempt": 1, "result": [[1, 2], [3, 4]]},
        ]
        logs = [{"term": 1, "msg": command} for command in commands]
        for committed in (2, 3):
            storage = RaftStorage(database)
            storage.save_state(1, None, logs, committed)
            storage.close()
            app = create_app("node_1", database, {"node_1": "http://127.0.0.1:1"},
                             election_timeout=(60, 65), event_dir=root / "events", run_id="restore-test")
            async with app.router.lifespan_context(app):
                observed = snapshot(app.state.coordinator, app.state.node)
                assert observed["counts"] == {"PENDING": 1, "RUNNING": int(committed == 2),
                                              "COMPLETED": int(committed == 3), "FAILED": 0}
                assert observed["tasks"][0]["completed_by"] == ("worker_1" if committed == 3 else None)
                assert observed["applied_length"] == committed
                assert len(app.state.node.logs) == 3

        events = [json.loads(line) for path in (root / "events").glob("*.jsonl")
                  for line in path.read_text().splitlines()]
        restored = sorted((item for item in events if item["event_type"] == "queue.restored"),
                          key=lambda item: item["applied_length"])
        assert len(restored) == 2
        assert restored[0]["counts"]["RUNNING"] == 1
        assert restored[1]["counts"]["COMPLETED"] == 1
        assert all(item["level"] == "INFO" for item in restored)
        statistics = EventStatistics()
        for event in events:
            statistics.add(event)
        result = statistics.result()
        assert [item["event_type"] for item in result["highlights"]] == ["queue.restored", "queue.restored"]
        assert result["task_retries"] == 0
        assert result["completed_tiles"] is None
    print("Restart restores only committed task state and records a summary without counting replayed work again.")


if __name__ == "__main__":
    asyncio.run(test_queue_restoration())
